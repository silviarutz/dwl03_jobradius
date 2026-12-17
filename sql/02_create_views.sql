-- =====================================================================
-- DWL03 – Online Job Market Demand in Switzerland (JobRadius)
-- Gold layer: views for Tableau and the business questions (BIQ 1–3)
--
-- Run after 01_create_gold_schema.sql.
-- The views are created in dependency order. CREATE OR REPLACE makes the
-- script safe to run again on the live database.
--
--   v_job_posting_history   all Adzuna snapshots with category name
--   v_job_posting_current   only the latest completely loaded snapshot
--   v_biq1_job_ads          BIQ 1: current job ads by job category and region
--   v_biq2_canton           BIQ 2: registrations, bankruptcies and job ads per canton (per 1,000 inhabitants)
--   v_biq2_zefix_monthly    BIQ 2: registrations and bankruptcies per month and canton
--   v_biq3_grossregion      BIQ 3: Adzuna job ads vs. BFS vacancies per Grossregion
-- =====================================================================

SET search_path TO gold, public;


-- ---------------------------------------------------------------------
-- Job postings: history and current snapshot
-- ---------------------------------------------------------------------

-- All weekly snapshots, with the readable Adzuna category
CREATE OR REPLACE VIEW gold.v_job_posting_history AS
SELECT f.job_id,
       f.job_title,
       c.category,
       f.company_name,
       f.canton_code,
       f.region,
       f.created_date,
       f.date_key,
       f.snapshot_week
FROM gold.fact_job_posting f
LEFT JOIN gold.dim_category_adzuna c ON f.category_key = c.category_key;

-- Only the latest snapshot whose weekly load finished
-- (incomplete loads are ignored, so a half-loaded week never shows up in Tableau)
CREATE OR REPLACE VIEW gold.v_job_posting_current AS
SELECT job_id,
       job_title,
       category,
       company_name,
       canton_code,
       region,
       created_date,
       date_key,
       snapshot_week
FROM gold.v_job_posting_history
WHERE snapshot_week = (
    SELECT MAX(snapshot_week)
    FROM gold.load_log_adzuna
    WHERE load_status IN ('COMPLETE', 'COMPLETE_WITH_SKIPPED_PAGES')
);


-- ---------------------------------------------------------------------
-- BIQ 1: Which jobs are in demand, and where?
-- ---------------------------------------------------------------------

-- Current job ads with a simplified job category derived from the title:
--   1. 'Data & Analytics' – title mentions data, analytics, BI, AI/KI, ML …
--   2. 'IT'               – title mentions software, developer, cloud, security …
--                            or Adzuna category 'IT-Stellen'
--   3. 'Unknown'          – no Adzuna category
--   4. otherwise the Adzuna category
CREATE OR REPLACE VIEW gold.v_biq1_job_ads AS
SELECT j.job_id,
       j.job_title,
       j.category AS adzuna_category,
       CASE
           WHEN j.job_title ~* '(data|daten|analyst|analytics|machine learning|business intelligence)'
             OR j.job_title ~  '\m(BI|KI|AI|ML)\M'                           -- whole words, case-sensitive
               THEN 'Data & Analytics'
           WHEN j.job_title ~* '(software|developer|entwickler|devops|cloud|informatik|informatiker|cyber|security|netzwerk|network|sap )'
             OR j.job_title ~  '\mIT\M'
             OR j.category = 'IT-Stellen'
               THEN 'IT'
           WHEN j.category IS NULL OR j.category = 'Unknown'
               THEN 'Unknown'
           ELSE j.category
       END AS job_category,
       j.canton_code,
       c.canton_name,
       c.grossregion_nr,
       c.grossregion,
       j.created_date,
       j.snapshot_week
FROM gold.v_job_posting_current j
LEFT JOIN gold.dim_canton c ON c.canton_code::text = j.canton_code;


-- ---------------------------------------------------------------------
-- BIQ 2: How do company dynamics relate to job demand per canton?
-- ---------------------------------------------------------------------

-- One row per canton: last 12 months of Zefix events, current job ads,
-- latest population, and the same figures per 1,000 inhabitants
CREATE OR REPLACE VIEW gold.v_biq2_canton AS
WITH reg AS (          -- Zefix: last 12 months
    SELECT canton_code,
           SUM(is_new_registration)                                   AS registrations_12m,
           COUNT(DISTINCT company_uid) FILTER (WHERE is_bankruptcy = 1) AS bankruptcies_12m
    FROM gold.fact_register_event
    WHERE date_key >= TO_CHAR(CURRENT_DATE - INTERVAL '1 year', 'YYYYMMDD')::integer
    GROUP BY canton_code
),
ads AS (               -- Adzuna: current snapshot, unknown canton excluded
    SELECT canton_code,
           COUNT(*) AS job_ads
    FROM gold.v_job_posting_current
    WHERE canton_code <> 'XX'
    GROUP BY canton_code
),
pop AS (               -- BFS: latest available year
    SELECT canton_code,
           population
    FROM gold.fact_population
    WHERE year = (SELECT MAX(year) FROM gold.fact_population)
)
SELECT c.canton_code,
       c.canton_name,
       c.grossregion_nr,
       c.grossregion,
       pop.population,
       reg.registrations_12m,
       reg.bankruptcies_12m,
       COALESCE(ads.job_ads, 0::bigint)                                                        AS job_ads,
       ROUND(1000.0 * reg.registrations_12m::numeric / pop.population::numeric, 2)              AS registrations_per_1000,
       ROUND(1000.0 * reg.bankruptcies_12m::numeric  / pop.population::numeric, 2)              AS bankruptcies_per_1000,
       ROUND(1000.0 * COALESCE(ads.job_ads, 0::bigint)::numeric / pop.population::numeric, 2)   AS job_ads_per_1000,
       ROUND(1.0 * ads.job_ads::numeric / NULLIF(reg.registrations_12m, 0)::numeric, 3)        AS job_ads_per_registration
FROM gold.dim_canton c
JOIN      pop ON pop.canton_code = c.canton_code
LEFT JOIN reg ON reg.canton_code = c.canton_code
LEFT JOIN ads ON ads.canton_code = c.canton_code::text;

-- Monthly time series of registrations and bankruptcies per canton
-- (bankruptcies = distinct companies, so several publications per bankruptcy count once)
CREATE OR REPLACE VIEW gold.v_biq2_zefix_monthly AS
SELECT MAKE_DATE(d.year::integer, d.month::integer, 1)               AS month_start,
       d.year,
       d.month,
       e.canton_code,
       c.canton_name,
       c.grossregion_nr,
       c.grossregion,
       SUM(e.is_new_registration)                                   AS registrations,
       COUNT(DISTINCT e.company_uid) FILTER (WHERE e.is_bankruptcy = 1) AS bankruptcies
FROM gold.fact_register_event e
JOIN gold.dim_date   d ON d.date_key    = e.date_key
JOIN gold.dim_canton c ON c.canton_code = e.canton_code
GROUP BY MAKE_DATE(d.year::integer, d.month::integer, 1),
         d.year, d.month, e.canton_code, c.canton_name, c.grossregion_nr, c.grossregion;


-- ---------------------------------------------------------------------
-- BIQ 3: Do online job ads reflect the official vacancy statistics?
-- ---------------------------------------------------------------------

-- Share of Adzuna job ads vs. share of BFS vacancies per Grossregion
-- (Adzuna: current snapshot; BFS: latest quarter; Switzerland total excluded)
CREATE OR REPLACE VIEW gold.v_biq3_grossregion AS
WITH ads AS (
    SELECT c.grossregion_nr,
           COUNT(*) AS job_ads
    FROM gold.v_job_posting_current j
    JOIN gold.dim_canton c ON c.canton_code::text = j.canton_code
    WHERE j.canton_code <> 'XX'
    GROUP BY c.grossregion_nr
),
bfs AS (
    SELECT grossregion_nr,
           vacancies,
           year,
           quarter
    FROM gold.fact_vacancy
    WHERE grossregion_nr <> 0
      AND date_key = (SELECT MAX(date_key) FROM gold.fact_vacancy)
)
SELECT g.grossregion_nr,
       g.grossregion,
       ads.job_ads,
       ROUND(100.0 * ads.job_ads::numeric / SUM(ads.job_ads) OVER (), 1)                       AS job_ads_share_pct,
       ROUND(bfs.vacancies::numeric, 0)                                                       AS bfs_vacancies,
       ROUND((100.0::double precision * bfs.vacancies / SUM(bfs.vacancies) OVER ())::numeric, 1) AS bfs_share_pct,
       bfs.year || 'Q' || bfs.quarter                                                         AS bfs_period,
       (SELECT MAX(snapshot_week) FROM gold.v_job_posting_current)                            AS adzuna_period
FROM gold.dim_grossregion g
JOIN ads USING (grossregion_nr)
JOIN bfs USING (grossregion_nr)
WHERE NOT g.is_total;
