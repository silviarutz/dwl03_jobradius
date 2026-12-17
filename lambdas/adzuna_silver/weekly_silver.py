
import json
import io
import re
from datetime import datetime
from zoneinfo import ZoneInfo

import boto3
import pandas as pd
from botocore.exceptions import ClientError

# ==================================================
# 1. CONFIGURATION
# ==================================================

BUCKET = "hslu-dwl03-datanchill-prod"

BRONZE_BASE = (
    "bronze/adzuna/job_postings/switzerland/"
)

SILVER_BASE = (
    "silver/adzuna/job_postings/"
)

CONTROL_BASE = (
    "bronze/adzuna/job_postings/_control/weekly/"
)

s3 = boto3.client("s3")
lambda_client = boto3.client("lambda")

GOLD_FUNCTION_NAME = "adzuna_gold"



def get_current_week():
    now = datetime.now(ZoneInfo("Europe/Zurich"))
    year, week, _ = now.isocalendar()
    return f"{year}-W{week:02d}"


def get_weekly_run(week_id):
    progress_key = (
        f"{CONTROL_BASE}week={week_id}/progress.json"
    )

    try:
        response = s3.get_object(
            Bucket=BUCKET,
            Key=progress_key
        )
    except ClientError as error:
        if error.response["Error"]["Code"] in (
            "NoSuchKey", "404", "NotFound"
        ):
            raise ValueError(
                f"No Weekly progress found for {week_id}"
            ) from error
        raise

    progress = json.loads(
        response["Body"].read().decode("utf-8")
    )

    if progress.get("mode") != "WEEKLY_LOAD":
        raise ValueError("Invalid Weekly Load mode")

    if progress.get("week") != week_id:
        raise ValueError("Weekly progress week mismatch")

    status = progress.get("status")

    if status not in (
        "COMPLETED",
        "COMPLETED_WITH_SKIPPED_PAGES"
    ):
        raise ValueError(
            f"Weekly Load is not completed: {status}"
        )

    run_id = progress.get("run_id")

    if not run_id:
        raise ValueError("Weekly Run ID is missing")

    return run_id, status


# ==================================================
# 2. CANTON AND REGION MAPPING
# ==================================================

REGIONS = {
    "Genferseeregion": ["GE", "VD", "VS"],
    "Espace Mittelland": ["BE", "FR", "SO", "NE", "JU"],
    "Nordwestschweiz": ["BS", "BL", "AG"],
    "Zürich": ["ZH"],
    "Ostschweiz": ["SG", "GR", "TG", "SH", "AR", "AI", "GL"],
    "Zentralschweiz": ["LU", "UR", "SZ", "OW", "NW", "ZG"],
    "Tessin": ["TI"]
}

CANTON_NAMES = {
    "Zürich": "ZH", "Bern": "BE", "Luzern": "LU",
    "Uri": "UR", "Schwyz": "SZ", "Obwalden": "OW",
    "Nidwalden": "NW", "Glarus": "GL", "Zug": "ZG",
    "Freiburg": "FR", "Fribourg": "FR",
    "Solothurn": "SO", "Basel-Stadt": "BS",
    "Basel-Landschaft": "BL", "Schaffhausen": "SH",
    "Appenzell Ausserrhoden": "AR",
    "Appenzell Innerrhoden": "AI",
    "St. Gallen": "SG", "Graubünden": "GR",
    "Aargau": "AG", "Thurgau": "TG",
    "Tessin": "TI", "Ticino": "TI",
    "Waadt": "VD", "Vaud": "VD",
    "Wallis": "VS", "Valais": "VS",
    "Neuenburg": "NE", "Neuchâtel": "NE",
    "Genf": "GE", "Genève": "GE",
    "Jura": "JU"
}

CANTON_TO_REGION = {
    canton: region
    for region, cantons in REGIONS.items()
    for canton in cantons
}


def get_canton(job):
    location = job.get("location") or {}
    areas = location.get("area") or []

    for area in areas:
        name = re.sub(r"^Kanton\s+", "", str(area)).strip()

        if name in CANTON_NAMES:
            return CANTON_NAMES[name]

        if name in CANTON_TO_REGION:
            return name

    return None


# ==================================================
# 3. READ BRONZE JSON FILES
# ==================================================

def read_bronze(bronze_prefix, week_id, run_id):
    jobs = []
    file_count = 0

    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=bronze_prefix
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]

            if not key.endswith(".json"):
                continue

            response = s3.get_object(
                Bucket=BUCKET,
                Key=key
            )

            data = json.loads(
                response["Body"].read().decode("utf-8")
            )

            if (
                data.get("mode") != "WEEKLY_LOAD"
                or data.get("week") != week_id
                or data.get("run_id") != run_id
            ):
                raise ValueError(
                    f"Unexpected Bronze file: {key}"
                )

            results = data.get("results", [])

            if not isinstance(results, list):
                raise ValueError(f"Invalid results: {key}")

            jobs.extend(results)
            file_count += 1

    if file_count == 0:
        raise ValueError("No Weekly Bronze JSON files found")

    print(f"JSON files read: {file_count}")
    print(f"Raw job entries: {len(jobs)}")

    return jobs, file_count


# ==================================================
# 4. CLEAN AND TRANSFORM
# ==================================================

def transform_jobs(jobs, week_id):
    rows = []

    for job in jobs:
        if not isinstance(job, dict):
            continue

        job_id = job.get("id")

        if job_id is None:
            continue

        canton = get_canton(job)

        rows.append({
            "job_id": str(job_id),
            "job_title": job.get("title"),
            "category": (job.get("category") or {}).get("label"),
            "company_name": (job.get("company") or {}).get(
                "display_name"
            ),
            "canton": canton,
            "region": CANTON_TO_REGION.get(canton),
            "created_date": job.get("created")
        })

    df = pd.DataFrame(
        rows,
        columns=[
            "job_id", "job_title", "category",
            "company_name", "canton", "region",
            "created_date"
        ]
    )

    if df.empty:
        raise ValueError("No valid job records found")

    # Standardize missing text values
    for column in [
        "job_title", "category", "company_name",
        "canton", "region"
    ]:
        df[column] = df[column].astype("string").str.strip()
        df[column] = df[column].replace("", pd.NA)

    # Standardize publication date
    df["created_date"] = pd.to_datetime(
        df["created_date"],
        errors="coerce",
        utc=True
    ).dt.date

    # Weekly snapshot week
    df["snapshot_week"] = week_id

    before = len(df)

    # One job ID per snapshot
    df = df.drop_duplicates(
        subset=["job_id"],
        keep="first"
    )

    print(f"Duplicate job IDs removed: {before - len(df)}")
    print(f"Unique jobs: {len(df)}")
    print(f"Missing cantons: {df['canton'].isna().sum()}")
    print(f"Missing regions: {df['region'].isna().sum()}")

    return df


# ==================================================
# 5. SAVE SILVER PARQUET
# ==================================================

def save_silver(df, silver_key):
    buffer = io.BytesIO()

    df.to_parquet(
        buffer,
        engine="pyarrow",
        index=False
    )

    try:
        s3.put_object(
            Bucket=BUCKET,
            Key=silver_key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
            IfNoneMatch="*"
        )
    except ClientError as error:
        if error.response["Error"]["Code"] in (
            "PreconditionFailed",
            "ConditionalRequestConflict",
            "412",
            "409"
        ):
            raise ValueError(
                "Silver file already exists. "
                "Existing data was not overwritten."
            ) from error
        raise

    print(f"Silver saved: s3://{BUCKET}/{silver_key}")


# ==================================================
# 5.1 TRIGGER GOLD LAYER
# ==================================================

def trigger_gold(silver_key):

    # Trigger Gold after the Silver file is available
    response = lambda_client.invoke(
        FunctionName=GOLD_FUNCTION_NAME,
        InvocationType="Event",
        Payload=json.dumps({
            "silver_key": silver_key
        }).encode("utf-8")
    )

    if response["StatusCode"] != 202:
        raise RuntimeError("Gold invocation failed")

    print(f"Gold invocation accepted: {silver_key}")



# ==================================================
# 6. LAMBDA HANDLER
# ==================================================

def lambda_handler(event, context):
    event = event or {}

    # Get week from S3 trigger or manual test
    if "Records" in event:
        from urllib.parse import unquote_plus

        record = event["Records"][0]
        key = unquote_plus(record["s3"]["object"]["key"])

        if not (
            key.startswith(CONTROL_BASE)
            and key.endswith("/completed.json")
        ):
            print("Not a Weekly completion file. Skipping.")
            return {"statusCode": 200, "body": "SKIPPED"}

        week_id = key.split("week=")[1].split("/")[0]

    else:
        week_id = event.get("week") or get_current_week()

    # Check Bronze completion status
    progress_key = (
        f"{CONTROL_BASE}week={week_id}/progress.json"
    )

    response = s3.get_object(
        Bucket=BUCKET,
        Key=progress_key
    )

    progress = json.loads(
        response["Body"].read().decode("utf-8")
    )

    bronze_status = progress.get("status")

    if bronze_status not in (
        "COMPLETED",
        "COMPLETED_WITH_SKIPPED_PAGES"
    ):
        print(
            f"Weekly Bronze {week_id} is not completed "
            f"({bronze_status}). Skipping."
        )

        return {
            "statusCode": 200,
            "body": json.dumps({
                "status": "WAITING_FOR_BRONZE",
                "week": week_id,
                "bronze_status": bronze_status
            })
        }

    # Get completed Weekly run
    run_id, bronze_status = get_weekly_run(week_id)

    bronze_prefix = (
        f"{BRONZE_BASE}"
        f"mode=WEEKLY_LOAD/"
        f"week={week_id}/"
        f"run_id={run_id}/CH/"
    )

    silver_key = (
        f"{SILVER_BASE}"
        f"mode=WEEKLY_LOAD/"
        f"week={week_id}/"
        f"run_id={run_id}/jobs.parquet"
    )

    # Do not process the same Weekly Load twice
    try:
        s3.head_object(
            Bucket=BUCKET,
            Key=silver_key
        )


        print("Weekly Silver already exists.")

        # Trigger Gold for the existing Silver file
        trigger_gold(silver_key)


        return {
            "statusCode": 200,
            "body": json.dumps({
                "status": "ALREADY_PROCESSED",
                "week": week_id,
                "run_id": run_id,
                "silver_key": silver_key
            })
        }

    except ClientError as error:
        if error.response["Error"]["Code"] not in (
            "404", "NoSuchKey", "NotFound"
        ):
            raise

    # Read and clean Weekly Bronze data
    jobs, file_count = read_bronze(
        bronze_prefix, week_id, run_id
    )

    df = transform_jobs(jobs, week_id)


    # Save unique jobs as Parquet
    save_silver(df, silver_key)

    # Trigger Gold after saving the Silver file
    trigger_gold(silver_key)

    return {
        "statusCode": 200,
        "body": json.dumps({
            "status": "SUCCESS",
            "week": week_id,
            "run_id": run_id,
            "bronze_status": bronze_status,
            "files_processed": file_count,
            "raw_jobs": len(jobs),
            "unique_jobs": len(df),
            "silver_key": silver_key
        })
    }
