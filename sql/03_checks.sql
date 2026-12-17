-- =====================================================================
-- DWL03 – Online Job Market Demand in Switzerland (JobRadius)
-- Data quality checks for the gold layer (Amazon RDS PostgreSQL)
--
-- Read-only: every statement is a SELECT, nothing is changed.
-- Run the queries one by one in DBeaver (Ctrl+Enter on a query) and
-- compare the result with the "Expected" comment above each query.
-- =====================================================================

SET search_path TO gold, public;


-- =====================================================================
-- 1. Overview
-- =====================================================================

-- 1.1 Row count of every table and view in the gold schema
-- Expected: all fact tables and views > 0 rows, dim_date = 4018 (2020–2030)
SELECT c.relname AS object_name,
       CASE c.relkind WHEN 'r' THEN 'table' WHEN 'v' THEN 'view' END AS object_type,
       (xpath('/row/n/text()',
              query_to_xml(format('SELECT COUNT(*) AS n FROM gold.%I', c.relname), false, true, '')))[1]::text::bigint
           AS row_count
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'gold' AND c.relkind IN ('r', 'v')
ORDER BY object_type, object_name;

-- 1.2 Time range covered by each fact table
-- Expected: the periods you loaded (e.g. Zefix 2022 until today, Adzuna since the first weekly load)
SELECT 'fact_job_posting' AS fact_table, MIN(d.full_date) AS first_date, MAX(d.full_date) AS last_date, COUNT(*) AS row_count
FROM fact_job_posting f LEFT JOIN dim_date d USING (date_key)
UNION ALL
SELECT 'fact_register_event', MIN(d.full_date), MAX(d.full_date), COUNT(*)
FROM fact_register_event f JOIN dim_date d USING (date_key)
UNION ALL
SELECT 'fact_population', MIN(d.full_date), MAX(d.full_date), COUNT(*)
FROM fact_population f JOIN dim_date d USING (date_key)
UNION ALL
SELECT 'fact_vacancy', MIN(d.full_date), MAX(d.full_date), COUNT(*)
FROM fact_vacancy f JOIN dim_date d USING (date_key);


-- =====================================================================
-- 2. Freshness: did the scheduled loads run?
-- =====================================================================

-- 2.1 Last load per table
-- Expected: Zefix within the last 1–2 days (Tue–Sat), Adzuna within the last 7 days,
--           BFS within the current quarter
SELECT 'fact_register_event' AS table_name, MAX(loaded_at) AS last_loaded_at FROM fact_register_event
UNION ALL SELECT 'fact_population', MAX(loaded_at) FROM fact_population
UNION ALL SELECT 'fact_vacancy',    MAX(loaded_at) FROM fact_vacancy
UNION ALL SELECT 'dim_company',     MAX(updated_at) FROM dim_company
UNION ALL SELECT 'load_log',        MAX(loaded_at) FROM load_log
UNION ALL SELECT 'load_log_adzuna', MAX(loaded_at)::timestamp FROM load_log_adzuna;

-- 2.2 Adzuna: the last 10 weekly snapshots
-- Expected: one snapshot per week without gaps, similar number of ads each week
SELECT snapshot_week,
       COUNT(*)               AS job_ads,
       COUNT(DISTINCT job_id) AS distinct_job_ids
FROM fact_job_posting
GROUP BY snapshot_week
ORDER BY snapshot_week DESC
LIMIT 10;

-- 2.3 Adzuna load log: loads that did not complete
-- (v_job_posting_current only uses weeks with COMPLETE / COMPLETE_WITH_SKIPPED_PAGES)
-- Expected: 0 rows (or only old test runs)
SELECT source_file, snapshot_week, rows_loaded, load_status, loaded_at
FROM load_log_adzuna
WHERE load_status NOT IN ('COMPLETE', 'COMPLETE_WITH_SKIPPED_PAGES')
ORDER BY loaded_at DESC;

-- 2.4 Adzuna: which week Tableau currently shows
-- Expected: the most recent Monday's week; if older, the last weekly load did not complete
SELECT MAX(snapshot_week) AS current_week_in_views,
       (SELECT MAX(snapshot_week) FROM fact_job_posting) AS latest_week_in_fact
FROM v_job_posting_current;

-- 2.5 Zefix: weekdays of the last 60 days without any register event
-- Expected: only public holidays (SOGC publishes Monday–Friday)
SELECT d.full_date, d.weekday_name
FROM dim_date d
WHERE d.full_date BETWEEN CURRENT_DATE - 60 AND CURRENT_DATE - 1
  AND d.day_of_week BETWEEN 1 AND 5
  AND NOT EXISTS (SELECT 1 FROM fact_register_event f WHERE f.date_key = d.date_key)
ORDER BY d.full_date;


-- =====================================================================
-- 3. Completeness: missing keys and unknown values
-- =====================================================================

-- 3.1 fact_job_posting: optional foreign keys that are empty
-- Expected: 0 or a small share (ads without a recognised canton or category)
SELECT COUNT(*)                                        AS total_rows,
       COUNT(*) FILTER (WHERE date_key     IS NULL)    AS missing_date,
       COUNT(*) FILTER (WHERE canton_code  IS NULL)    AS missing_canton,
       COUNT(*) FILTER (WHERE canton_code  = 'XX')     AS unknown_canton,
       COUNT(*) FILTER (WHERE category_key IS NULL)    AS missing_category,
       ROUND(100.0 * COUNT(*) FILTER (WHERE canton_code IS NULL OR canton_code = 'XX')
             / NULLIF(COUNT(*), 0), 1)                 AS pct_without_canton
FROM fact_job_posting;

-- 3.2 fact_register_event: unknown canton or legal form
-- Expected: 0 or a very small share
SELECT COUNT(*)                                          AS total_rows,
       COUNT(*) FILTER (WHERE canton_code = 'XX')        AS unknown_canton,
       COUNT(*) FILTER (WHERE legal_form_code IS NULL)   AS missing_legal_form
FROM fact_register_event;

-- 3.3 Register events without any event flag
-- Expected: only events of other mutation types (check mutation_types)
SELECT mutation_types, COUNT(*) AS events
FROM fact_register_event
WHERE is_new_registration + is_deletion + is_dissolution + is_bankruptcy
    + is_name_change + is_purpose_change + is_address_change + is_management_change = 0
GROUP BY mutation_types
ORDER BY events DESC
LIMIT 20;

-- 3.4 Cantons without a Grossregion
-- Expected: only 'XX'
SELECT canton_code, canton_name
FROM dim_canton
WHERE grossregion_nr IS NULL;

-- 3.5 fact_population: number of cantons per year
-- Expected: 26 per year
SELECT year, COUNT(DISTINCT canton_code) AS cantons, SUM(population) AS population_ch
FROM fact_population
GROUP BY year
ORDER BY year;


-- =====================================================================
-- 4. Consistency: do the numbers add up?
-- =====================================================================

-- 4.1 BFS vacancies: sum of the 7 Grossregionen vs. Switzerland total
-- Expected: diff_pct close to 0 (small differences come from BFS rounding)
SELECT v.year, v.quarter,
       SUM(v.vacancies) FILTER (WHERE NOT g.is_total) AS sum_regions,
       SUM(v.vacancies) FILTER (WHERE g.is_total)     AS switzerland_total,
       ROUND((100 * (SUM(v.vacancies) FILTER (WHERE NOT g.is_total)
                   - SUM(v.vacancies) FILTER (WHERE g.is_total))
             / NULLIF(SUM(v.vacancies) FILTER (WHERE g.is_total), 0))::numeric, 2) AS diff_pct
FROM fact_vacancy v
JOIN dim_grossregion g USING (grossregion_nr)
GROUP BY v.year, v.quarter
ORDER BY v.year, v.quarter;

-- 4.2 BFS vacancies: quarters with fewer than 8 rows (7 regions + total)
-- Expected: 0 rows
SELECT year, quarter, COUNT(*) AS regions
FROM fact_vacancy
GROUP BY year, quarter
HAVING COUNT(*) <> 8
ORDER BY year, quarter;

-- 4.3 fact_vacancy: year/quarter columns match the date_key
-- Expected: 0 rows
SELECT v.date_key, v.year, v.quarter, d.year AS date_year, d.quarter AS date_quarter
FROM fact_vacancy v
JOIN dim_date d USING (date_key)
WHERE v.year <> d.year OR v.quarter <> d.quarter;

-- 4.4 Register events whose canton differs from the company's current canton
-- Expected: a small share (companies that moved; about 4% when last checked)
SELECT COUNT(*) AS events,
       COUNT(*) FILTER (WHERE f.canton_code <> c.canton_code) AS canton_differs,
       ROUND(100.0 * COUNT(*) FILTER (WHERE f.canton_code <> c.canton_code)
             / NULLIF(COUNT(*), 0), 1) AS pct
FROM fact_register_event f
JOIN dim_company c USING (company_uid);

-- 4.5 Adzuna: job ads that appear in several weekly snapshots
-- Expected: many ads appear 2+ times; use COUNTD(job_id) in Tableau
SELECT weeks_listed, COUNT(*) AS job_ads
FROM (SELECT job_id, COUNT(*) AS weeks_listed FROM fact_job_posting GROUP BY job_id) t
GROUP BY weeks_listed
ORDER BY weeks_listed;


-- =====================================================================
-- 5. Structure: keys and indexes
-- =====================================================================

-- 5.1 Foreign keys
-- Expected: 14 rows
SELECT conrelid::regclass AS from_table,
       conname,
       pg_get_constraintdef(oid) AS definition
FROM pg_constraint
WHERE connamespace = 'gold'::regnamespace AND contype = 'f'
ORDER BY 1, 2;

-- 5.2 Indexes
-- Expected: one primary key index per table, plus the ix_* indexes on the foreign keys
SELECT tablename, indexname, indexdef
FROM pg_indexes
WHERE schemaname = 'gold'
ORDER BY tablename, indexname;
