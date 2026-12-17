# JobRadius – Online Job Market Demand in Switzerland

Group project for the module **Data Warehouse and Data Lake Systems (DWL03)** at HSLU, 2026.
The pipeline collects job ads (Adzuna), commercial register publications (Zefix / SOGC) and
official BFS statistics (vacancies, population), stores them in an S3 data lake and loads
them into a PostgreSQL data warehouse on Amazon RDS for analysis in Tableau.

> ⚠️ No credentials are stored in this repository. All secrets are read from
> Lambda environment variables at runtime.

## Repository structure

```
lambdas/   AWS Lambda functions (Python), one folder per function
sql/       Data warehouse: schema, views and data quality checks
```

## Architecture

The pipeline follows the medallion architecture (bronze → silver → gold):

```
APIs (Adzuna, Zefix, BFS)
        │  *_ingest           (Amazon EventBridge Scheduler)
        ▼
S3 bronze – raw JSON          s3://hslu-dwl03-datanchill-prod/
        │  *_silver           (cleaning, flattening)
        ▼
S3 silver – Parquet / JSONL   s3://hslu-dwl03-datanchill-prod/silver/
        │  *_gold             (upsert into the star schema)
        ▼
Amazon RDS PostgreSQL – schema gold  ──►  Tableau
```

## Lambda functions (`lambdas/`)

| Source | Layer  | Function               | Purpose |
|--------|--------|------------------------|---------|
| Adzuna | Bronze | `adzuna-api-ingestion` | Fetches job ads from the Adzuna API (`weekly_load.py` for the weekly load) |
| Adzuna | Silver | `adzuna_silver`        | Cleans and transforms the raw job ads (`initial_silver.py`, `weekly_silver.py`) and calls `adzuna_gold` |
| Adzuna | Gold   | `adzuna_gold`          | Loads job ads into the warehouse (`adzuna_gold_initial.py` for the first full load) |
| Zefix  | Bronze | `zefix_ingest`         | Fetches SOGC publications from the Zefix API |
| Zefix  | Silver | `zefix_silver`         | Cleans the publications and writes Parquet |
| Zefix  | Gold   | `zefix_gold`           | Loads companies and register events into the warehouse |
| BFS    | Bronze | `bfs-ingest`           | Fetches BFS vacancy and population data and writes JSONL to silver (no separate silver function) |
| BFS    | Gold   | `bfs_gold`             | Loads vacancies and population into the warehouse |

Entry point of each function: `lambda_function.lambda_handler`.

### Scheduling

| Function | Schedule |
|----------|----------|
| `adzuna-api-ingestion` | Weekly load every Monday 06:00 (Europe/Zurich); continuation runs at 06:20, 06:40, 07:20 and 07:40 finish the download if it is not complete |
| `zefix_ingest` | Tuesday–Saturday 06:00 UTC (publications of the previous day) |
| `zefix_gold` | Tuesday–Saturday 07:00 UTC, catch-up run in case an S3 event was missed |
| `bfs-ingest` | Checks for new quarterly data (TODO: add cron expression) |

The silver and gold functions are started by S3 events or directly by the previous function.

### Environment variables

Only the names are listed here, never the values.

| Function(s) | Variables |
|-------------|-----------|
| `adzuna-api-ingestion` | `ADZUNA_APP_ID`, `ADZUNA_APP_KEY` |
| `zefix_ingest` | `ZEFIX_USER`, `ZEFIX_PASSWORD` |
| `zefix_silver` | `SILVER_BUCKET` |
| `adzuna_gold`, `zefix_gold`, `bfs_gold` | `ENDPOINT`, `DB_NAME`, `USERNAME`, `PASSWORD` |

### Deployment

1. Create the Lambda function in AWS (runtime Python 3.x).
2. Upload the code from the corresponding folder (zip the folder contents).
3. Set the environment variables listed above.
4. Attach an IAM role with access to S3, RDS and CloudWatch Logs.
5. Add layers for external libraries: AWS SDK for pandas (`awswrangler`) for the silver functions, a PostgreSQL driver for the gold functions.

## Data warehouse (`sql/`)

Schema `gold` in Amazon RDS PostgreSQL, modelled as a fact constellation (galaxy schema):
four fact tables share the dimensions `dim_date` and `dim_canton`.

| Type | Tables |
|------|--------|
| Facts | `fact_job_posting` (Adzuna), `fact_register_event` (Zefix), `fact_population` (BFS), `fact_vacancy` (BFS) |
| Shared dimensions | `dim_date`, `dim_canton`, `dim_grossregion` |
| Other dimensions | `dim_category_adzuna`, `dim_company`, `dim_legal_form` |
| Load logs | `load_log`, `load_log_adzuna` |

### Views

| View | Purpose |
|------|---------|
| `v_job_posting_history` | All Adzuna snapshots with category name |
| `v_job_posting_current` | Latest completely loaded Adzuna snapshot |
| `v_biq1_job_ads` | BIQ 1: current job ads by job category and region |
| `v_biq2_canton` | BIQ 2: registrations, bankruptcies and job ads per canton, per 1,000 inhabitants |
| `v_biq2_zefix_monthly` | BIQ 2: registrations and bankruptcies per month and canton |
| `v_biq3_grossregion` | BIQ 3: share of Adzuna job ads vs. share of BFS vacancies per Grossregion |

### Setup

Run the scripts in this order (e.g. in DBeaver):

| Script | Content |
|--------|---------|
| `sql/01_create_gold_schema.sql` | Schema, tables, keys, indexes and reference data (cantons, Grossregionen, calendar 2020–2030) |
| `sql/02_create_views.sql` | Views for Tableau and the business questions |
| `sql/03_checks.sql` | Read-only data quality checks (row counts, freshness, completeness, consistency) |

`01` and `02` can be run again on an existing database: they only create what is missing
and do not change existing data.

### Notes for analysis

- Count job ads with `COUNTD(job_id)`: an ad appears once per weekly snapshot.
- `fact_vacancy` contains Grossregion `0` = Switzerland total. Exclude it when summing regions (`is_total = false`).
- BFS vacancies only exist per Grossregion. In Tableau, `fact_vacancy` is related to `dim_canton` via `grossregion_nr` (n:m relationship, no foreign key).

## Authors

Silvia Rutz, Fabian Vogel, Stefni Perera – HSLU, Data Warehouse and Data Lake Systems (DWL03), 2026
