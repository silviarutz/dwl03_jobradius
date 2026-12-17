
import json
import os

import boto3
import pandas as pd
import awswrangler as wr
import pg8000.native

# ==================================================
# 1. CONFIGURATION
# ==================================================

BUCKET = "hslu-dwl03-datanchill-prod"

SILVER_PREFIX = "silver/adzuna/job_postings/"

INITIAL_LOAD_KEY = (
    "silver/adzuna/job_postings/"
    "mode=INITIAL_LOAD/"
    "run_id=20261112_181612_463803/"
    "jobs.parquet"
)

VALID_CANTONS = {
    "ZH", "BE", "LU", "UR", "SZ", "OW", "NW",
    "GL", "ZG", "FR", "SO", "BS", "BL",
    "SH", "AR", "AI", "SG", "GR", "AG",
    "TG", "TI", "VD", "VS", "NE", "GE", "JU"
}

s3 = boto3.client("s3")


# ==================================================
# 2. POSTGRESQL CONNECTION
# ==================================================

def connect():

    # Connect to the shared PostgreSQL database
    con = pg8000.native.Connection(
        host=os.environ["ENDPOINT"],
        database=os.environ["DB_NAME"],
        user=os.environ["USERNAME"],
        password=os.environ["PASSWORD"],
        port=5432,
        ssl_context=True,
        timeout=10
    )

    return con


# ==================================================
# 3. READ SILVER FILE
# ==================================================

def read_silver_file(bucket, key):

    # Read the Parquet file from S3
    path = f"s3://{bucket}/{key}"
    df = wr.s3.read_parquet(path=path)

    print(f"Silver file: {key}")
    print(f"Rows loaded: {len(df)}")

    # Check required columns
    required_columns = [
        "job_id",
        "job_title",
        "category",
        "company_name",
        "canton",
        "region",
        "created_date",
        "snapshot_week"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    # Standardize canton codes
    df["canton_code"] = (
        df["canton"]
        .fillna("XX")
        .astype(str)
        .str.upper()
        .str.strip()
    )

    df.loc[
        ~df["canton_code"].isin(VALID_CANTONS),
        "canton_code"
    ] = "XX"

    # Create date key (same format as Zefix Gold)
    dates = pd.to_datetime(
        df["created_date"],
        errors="coerce"
    )

    df["date_key"] = dates.dt.strftime("%Y%m%d")
    df["date_key"] = pd.to_numeric(
        df["date_key"],
        errors="coerce"
    ).astype("Int64")

    # Remove duplicate jobs within the same snapshot
    df = df.drop_duplicates(
        subset=["job_id", "snapshot_week"]
    ).copy()

    print(f"Rows after deduplication: {len(df)}")

    return df


# ==================================================
# 4. CONVERT DATA TYPES
# ==================================================

def to_python(df):

    # Convert missing pandas values to Python None
    df = df.astype(object).where(
        pd.notna(df), None
    )

    return df


# ==================================================
# 5. CREATE ADZUNA GOLD TABLES
# ==================================================

def create_gold_tables(con):

    # Use the existing shared Gold schema
    con.run("CREATE SCHEMA IF NOT EXISTS gold")

    # Adzuna job categories
    con.run("""
        CREATE TABLE IF NOT EXISTS gold.dim_category_adzuna (
            category_key BIGINT GENERATED ALWAYS AS IDENTITY
                PRIMARY KEY,
            category TEXT NOT NULL UNIQUE
        )
    """)

    # Historical job postings
    con.run("""
        CREATE TABLE IF NOT EXISTS gold.fact_job_posting (
            job_id TEXT NOT NULL,
            snapshot_week TEXT NOT NULL,
            job_title TEXT,
            category_key BIGINT REFERENCES
                gold.dim_category_adzuna(category_key),
            company_name TEXT,
            canton_code TEXT,
            region TEXT,
            created_date DATE,
            date_key INTEGER,
            PRIMARY KEY (job_id, snapshot_week)
        )
    """)

    # Separate Adzuna load log
    con.run("""
        CREATE TABLE IF NOT EXISTS gold.load_log_adzuna (
            source_file TEXT PRIMARY KEY,
            snapshot_week TEXT NOT NULL,
            rows_loaded INTEGER NOT NULL,
            loaded_at TIMESTAMPTZ NOT NULL
                DEFAULT CURRENT_TIMESTAMP
        )
    """)

    print("Adzuna Gold tables are ready")


# ==================================================
# 6. CREATE CURRENT AND HISTORY VIEWS
# ==================================================

def create_gold_views(con):

    # History: all stored snapshots
    con.run("""
        CREATE OR REPLACE VIEW
            gold.v_job_posting_history AS
        SELECT
            f.job_id,
            f.job_title,
            c.category,
            f.company_name,
            f.canton_code,
            f.region,
            f.created_date,
            f.date_key,
            f.snapshot_week
        FROM gold.fact_job_posting f
        LEFT JOIN gold.dim_category_adzuna c
            ON f.category_key = c.category_key
    """)

    # Current: latest successfully loaded snapshot
    con.run("""
        CREATE OR REPLACE VIEW
            gold.v_job_posting_current AS
        SELECT *
        FROM gold.v_job_posting_history
        WHERE snapshot_week = (
            SELECT MAX(snapshot_week)
            FROM gold.load_log_adzuna
        )
    """)

    print("Current and History views are ready")


# ==================================================
# 7. LOAD SILVER DATA INTO GOLD
# ==================================================

def load_file(con, key):

    # Skip files already loaded successfully
    existing = con.run(
        """
        SELECT source_file
        FROM gold.load_log_adzuna
        WHERE source_file = :source_file
        """,
        source_file=key
    )

    if existing:
        print(f"Already loaded: {key}")
        return {
            "status": "SKIPPED",
            "reason": "Already loaded"
        }

    # Read and prepare Silver data
    df = read_silver_file(BUCKET, key)

    if df.empty:
        raise ValueError("Silver file is empty")

    # Validate job IDs and snapshot weeks
    df["job_id"] = df["job_id"].astype("string").str.strip()
    df["snapshot_week"] = (
        df["snapshot_week"].astype("string").str.strip()
    )

    if df["job_id"].isna().any():
        raise ValueError("Missing job IDs")

    if (df["job_id"] == "").any():
        raise ValueError("Empty job IDs")

    if df["snapshot_week"].isna().any():
        raise ValueError("Missing snapshot weeks")

    if (df["snapshot_week"] == "").any():
        raise ValueError("Empty snapshot weeks")

    weeks = df["snapshot_week"].unique().tolist()

    if len(weeks) != 1:
        raise ValueError(
            f"Expected one snapshot week, found: {weeks}"
        )

    snapshot_week = str(weeks[0])

    # Prepare text fields
    for col in [
        "job_title",
        "category",
        "company_name",
        "region"
    ]:
        df[col] = df[col].astype("string").str.strip()

    # Prepare dates
    df["created_date"] = pd.to_datetime(
        df["created_date"],
        errors="coerce"
    ).dt.date

    df = to_python(df)

    # Insert unique categories
    categories = sorted({
        str(value)
        for value in df["category"]
        if value is not None and str(value) != ""
    })

    for category in categories:
        con.run(
            """
            INSERT INTO gold.dim_category_adzuna (category)
            VALUES (:category)
            ON CONFLICT (category) DO NOTHING
            """,
            category=category
        )

    # Retrieve category keys
    category_rows = con.run("""
        SELECT category_key, category
        FROM gold.dim_category_adzuna
    """)

    category_map = {
        category: category_key
        for category_key, category in category_rows
    }

    # Prepare batch inserts
    columns = [
        "job_id",
        "snapshot_week",
        "job_title",
        "category_key",
        "company_name",
        "canton_code",
        "region",
        "created_date",
        "date_key"
    ]

    batch_size = 200
    rows = []

    for record in df.to_dict("records"):

        category = record["category"]

        category_key = (
            category_map.get(category)
            if category is not None
            else None
        )

        rows.append((
            str(record["job_id"]),
            str(record["snapshot_week"]),
            record["job_title"],
            category_key,
            record["company_name"],
            record["canton_code"],
            record["region"],
            record["created_date"],
            (
                int(record["date_key"])
                if record["date_key"] is not None
                else None
            )
        ))

    # Insert jobs in batches
    for start in range(0, len(rows), batch_size):

        batch = rows[start:start + batch_size]
        placeholders = []
        parameters = {}

        for i, row in enumerate(batch):

            names = []

            for j, value in enumerate(row):
                name = f"p_{i}_{j}"
                names.append(f":{name}")
                parameters[name] = value

            placeholders.append(
                "(" + ", ".join(names) + ")"
            )

        sql = f"""
            INSERT INTO gold.fact_job_posting (
                {", ".join(columns)}
            )
            VALUES {", ".join(placeholders)}
            ON CONFLICT (job_id, snapshot_week)
            DO UPDATE SET
                job_title = EXCLUDED.job_title,
                category_key = EXCLUDED.category_key,
                company_name = EXCLUDED.company_name,
                canton_code = EXCLUDED.canton_code,
                region = EXCLUDED.region,
                created_date = EXCLUDED.created_date,
                date_key = EXCLUDED.date_key
        """

        con.run(sql, **parameters)

    # Record the successfully loaded file
    con.run(
        """
        INSERT INTO gold.load_log_adzuna (
            source_file,
            snapshot_week,
            rows_loaded
        )
        VALUES (
            :source_file,
            :snapshot_week,
            :rows_loaded
        )
        """,
        source_file=key,
        snapshot_week=snapshot_week,
        rows_loaded=len(rows)
    )

    print(f"Gold rows processed: {len(rows)}")
    print(f"Snapshot week: {snapshot_week}")

    return {
        "status": "LOADED",
        "snapshot_week": snapshot_week,
        "rows_processed": len(rows)
    }


# ==================================================
# 8. LAMBDA HANDLER - INITIAL LOAD
# ==================================================

def lambda_handler(event, context):

    # Use the existing Initial Load Silver file
    key = event.get("silver_key", INITIAL_LOAD_KEY)

    # Only accept Adzuna Silver Parquet files
    if (
        not key.startswith(SILVER_PREFIX)
        or not key.endswith("/jobs.parquet")
    ):
        raise ValueError("Invalid Adzuna Silver file")

    con = connect()

    try:
        # Create tables and views if necessary
        con.run("BEGIN")

        create_gold_tables(con)
        create_gold_views(con)

        con.run("COMMIT")

        # Load the Initial Load as one transaction
        con.run("BEGIN")

        result = load_file(con, key)

        con.run("COMMIT")

        # Verify Gold data
        history_count = con.run("""
            SELECT COUNT(*)
            FROM gold.v_job_posting_history
        """)[0][0]

        current_count = con.run("""
            SELECT COUNT(*)
            FROM gold.v_job_posting_current
        """)[0][0]

        category_count = con.run("""
            SELECT COUNT(*)
            FROM gold.dim_category_adzuna
        """)[0][0]

        print(f"History jobs: {history_count}")
        print(f"Current jobs: {current_count}")
        print(f"Categories: {category_count}")

        return {
            "status": "SUCCESS",
            "load_result": result,
            "history_jobs": history_count,
            "current_jobs": current_count,
            "categories": category_count
        }

    except Exception:
        con.run("ROLLBACK")
        raise

    finally:
        con.close()
