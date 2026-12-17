
import json
import os
import re
import urllib.parse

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

WEEKLY_PATTERN = re.compile(
    r"^silver/adzuna/job_postings/"
    r"mode=WEEKLY_LOAD/"
    r"week=(\d{4}-W\d{2})/"
    r"run_id=[^/]+/jobs\.parquet$"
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

    # Add weekly load status without deleting existing data
    con.run("""
        ALTER TABLE gold.load_log_adzuna
        ADD COLUMN IF NOT EXISTS
            load_status TEXT NOT NULL DEFAULT 'COMPLETE'
    """)

    # Only one successfully imported file per snapshot week
    con.run("""
        CREATE UNIQUE INDEX IF NOT EXISTS
            ux_adzuna_load_week
        ON gold.load_log_adzuna (snapshot_week)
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
            WHERE load_status IN (
                'COMPLETE',
                'COMPLETE_WITH_SKIPPED_PAGES'
            )
        )
    """)

    print("Current and History views are ready")


# ==================================================
# 7. CHECK WEEKLY DOWNLOAD STATUS
# ==================================================

def get_load_status(key):

    # Initial Load was already completed successfully
    if key == INITIAL_LOAD_KEY:
        return "COMPLETE"

    # Extract week from the Weekly Silver path
    match = WEEKLY_PATTERN.fullmatch(key)

    if not match:
        raise ValueError(
            f"Invalid Weekly Silver path: {key}"
        )

    week = match.group(1)

    # Read the Bronze completion marker
    marker_key = (
        "bronze/adzuna/job_postings/"
        f"_control/weekly/week={week}/completed.json"
    )

    response = s3.get_object(
        Bucket=BUCKET,
        Key=marker_key
    )

    marker = json.loads(
        response["Body"].read().decode("utf-8")
    )

 
    # Read the recorded Bronze completion status
    bronze_status = marker.get("status")

    if bronze_status == "COMPLETED":
        load_status = "COMPLETE"

    elif bronze_status == "COMPLETED_WITH_SKIPPED_PAGES":
        load_status = "COMPLETE_WITH_SKIPPED_PAGES"

    else:
        raise ValueError(
            f"Unexpected Bronze status: {bronze_status}"
        )

    return load_status


# ==================================================
# 8. LOAD SILVER DATA INTO GOLD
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

    # Check that the Silver path matches its snapshot week
    if key != INITIAL_LOAD_KEY:
        match = WEEKLY_PATTERN.fullmatch(key)

        if not match or match.group(1) != snapshot_week:
            raise ValueError(
                "Silver snapshot week does not match S3 path"
            )

    # Skip a week that was already imported
    existing_week = con.run(
        """
        SELECT source_file
        FROM gold.load_log_adzuna
        WHERE snapshot_week = :snapshot_week
        """,
        snapshot_week=snapshot_week
    )

    if existing_week:
        print(f"Week already loaded: {snapshot_week}")
        return {
            "status": "SKIPPED",
            "reason": "Snapshot week already loaded",
            "snapshot_week": snapshot_week
        }

    # Check whether the Weekly Download was complete
    load_status = get_load_status(key)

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

    # Record the successfully loaded snapshot
    con.run(
        """
        INSERT INTO gold.load_log_adzuna (
            source_file,
            snapshot_week,
            rows_loaded,
            load_status
        )
        VALUES (
            :source_file,
            :snapshot_week,
            :rows_loaded,
            :load_status
        )
        """,
        source_file=key,
        snapshot_week=snapshot_week,
        rows_loaded=len(rows),
        load_status=load_status
    )

    print(f"Gold rows processed: {len(rows)}")
    print(f"Snapshot week: {snapshot_week}")
    print(f"Load status: {load_status}")

    return {
        "status": "LOADED",
        "snapshot_week": snapshot_week,
        "rows_processed": len(rows),
        "load_status": load_status
    }


# ==================================================
# 9. PROCESS ONE SILVER FILE
# ==================================================

def process_file(key):

    # Validate the Silver file path
    if (
        key != INITIAL_LOAD_KEY
        and not WEEKLY_PATTERN.fullmatch(key)
    ):
        raise ValueError(
            f"Invalid Adzuna Silver file: {key}"
        )

    con = connect()

    try:
        # Create or update Gold tables and views
        con.run("BEGIN")

        create_gold_tables(con)
        create_gold_views(con)

        con.run("COMMIT")

        # Import one snapshot in a transaction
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

        current_week_result = con.run("""
            SELECT MAX(snapshot_week)
            FROM gold.load_log_adzuna
            WHERE load_status IN (
                'COMPLETE',
                'COMPLETE_WITH_SKIPPED_PAGES'
            )
        """)

        current_week = current_week_result[0][0]

        print(f"History jobs: {history_count}")
        print(f"Current jobs: {current_count}")
        print(f"Current week: {current_week}")
        print(f"Categories: {category_count}")

        return {
            "status": "SUCCESS",
            "load_result": result,
            "history_jobs": history_count,
            "current_jobs": current_count,
            "current_week": current_week,
            "categories": category_count
        }

    except Exception:
        con.run("ROLLBACK")
        raise

    finally:
        con.close()


# ==================================================
# 10. LAMBDA HANDLER - INITIAL AND WEEKLY LOAD
# ==================================================

def lambda_handler(event, context):

    # Automatic Weekly Load from S3 event
    if "Records" in event:

        results = []

        for record in event["Records"]:

            if record.get("eventSource") != "aws:s3":
                raise ValueError("Unexpected event source")

            bucket = record["s3"]["bucket"]["name"]

            if bucket != BUCKET:
                raise ValueError("Unexpected S3 bucket")

            # Decode the S3 object key
            key = urllib.parse.unquote_plus(
                record["s3"]["object"]["key"]
            )

            print(f"S3 event received: {key}")

            result = process_file(key)
            results.append(result)

        return {
            "status": "SUCCESS",
            "files_processed": len(results),
            "results": results
        }

    # Manual test with a specific Silver file
    if "silver_key" in event:

        key = event["silver_key"]
        return process_file(key)

    # Default manual test: existing Initial Load
    return process_file(INITIAL_LOAD_KEY)
