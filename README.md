# AWS Lambda Functions – JobRadius Pipeline

This folder contains the source code of all AWS Lambda functions used in the
DWL03 project **"Online Job Market Demand in Switzerland"**.
The code was exported from AWS and is kept here for documentation and version control.

> ⚠️ No credentials are stored in this repository. All secrets are read from
> Lambda environment variables at runtime (see below).

## Architecture

The pipeline follows a medallion structure (ingest/bronze → silver → gold):

```
APIs (Adzuna, Zefix, BFS)
        │  *_ingest  (scheduled via Amazon EventBridge)
        ▼
S3 data lake – raw JSON
        │  *_silver  (cleaning, flattening)
        ▼
S3 data lake – cleaned data
        │  *_gold    (load into star schema)
        ▼
Amazon RDS – data warehouse  ──►  Tableau dashboard
```

## Functions

| Source | Layer  | Function               | Purpose |
|--------|--------|------------------------|---------|
| Adzuna | Ingest | `adzuna-api-ingestion` | Fetches job ads from the Adzuna API (`weekly_load.py` for the recurring load) |
| Adzuna | Silver | `adzuna_silver`        | Cleans and transforms raw job ads (`initial_silver.py`, `weekly_silver.py`) |
| Adzuna | Gold   | `adzuna_gold`          | Loads job ads into the data warehouse (`adzuna_gold_initial.py` for the first full load) |
| Zefix  | Ingest | `zefix_ingest`         | Fetches company register data from the Zefix API |
| Zefix  | Silver | `zefix_silver`         | Cleans and transforms Zefix data |
| Zefix  | Gold   | `zefix_gold`           | Loads company data into the data warehouse |
| BFS    | Ingest | `bfs-ingest`           | Fetches BFS vacancy statistics (Offene Stellen nach Grossregion) |
| BFS    | Gold   | `bfs_gold`             | Loads BFS vacancy data into the data warehouse |
| DWH    | –      | `data_warehouse_sql`   | Creates / maintains the data warehouse schema |

Entry point for each function: `lambda_function.lambda_handler`, unless noted otherwise.

## Environment variables

Only the variable names are listed here, never the values.

| Function(s) | Variables |
|-------------|-----------|
| `adzuna-api-ingestion` | `ADZUNA_APP_ID`, `ADZUNA_APP_KEY` |
| `zefix_ingest` | `ZEFIX_USER`, `ZEFIX_PASSWORD` |
| `adzuna_gold`, `zefix_gold`, `bfs_gold` | `ENDPOINT`, `DB_NAME`, `USERNAME`, `PASSWORD` |
| all ingest/silver functions | S3 bucket name (hslu-dwl03-datanchill-prod) |

## Scheduling

| Function | Trigger | Schedule |
|----------|---------|----------|
| `adzuna-api-ingestion` | EventBridge Scheduler | Every Monday 6:00 |
| `zefix_ingest` | EventBridge Scheduler | Every Tue - Sat 6:00 |
| `bfs-ingest` | EventBridge Scheduler | 2nd of each month |

## Deployment

1. Create the Lambda function in AWS (runtime Python 3.x).
2. Upload the code from the corresponding folder (zip the folder contents).
3. Set the environment variables listed above.
4. Attach an IAM role with access to S3, RDS and CloudWatch Logs.
5. Add a Lambda layer for external libraries if required (e.g. the database driver).

## Authors

Silvia Rutz, Fabian Vogel, Stefni Perera – HSLU, Data Warehouse and Data Lake Systems (DWL03), 2026
