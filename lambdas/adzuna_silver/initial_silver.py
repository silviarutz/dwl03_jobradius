
import json
import io
import re
from datetime import datetime
from zoneinfo import ZoneInfo

import boto3
import pandas as pd

# ==================================================
# 1. CONFIGURATION
# ==================================================

BUCKET = "hslu-dwl03-datanchill-prod"

RUN_ID = "20261112_181612_463803"

BRONZE_PREFIX = (
    "bronze/adzuna/job_postings/switzerland/"
    f"mode=INITIAL_LOAD/run_id={RUN_ID}/CH/"
)

SILVER_KEY = (
    "silver/adzuna/job_postings/"
    f"mode=INITIAL_LOAD/run_id={RUN_ID}/jobs.parquet"
)

s3 = boto3.client("s3")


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

def read_bronze():
    jobs = []
    file_count = 0

    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=BRONZE_PREFIX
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

            results = data.get("results", [])

            if not isinstance(results, list):
                raise ValueError(f"Invalid results: {key}")

            jobs.extend(results)
            file_count += 1

    if file_count == 0:
        raise ValueError("No Bronze JSON files found")

    print(f"JSON files read: {file_count}")
    print(f"Raw job entries: {len(jobs)}")

    return jobs, file_count


# ==================================================
# 4. CLEAN AND TRANSFORM
# ==================================================

def transform_jobs(jobs):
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

    # Initial Load snapshot week (Swiss local time)
    run_date = datetime.strptime(
        RUN_ID[:8], "%Y%m%d"
    ).replace(tzinfo=ZoneInfo("Europe/Zurich"))

    year, week, _ = run_date.isocalendar()
    df["snapshot_week"] = f"{year}-W{week:02d}"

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

def save_silver(df):
    buffer = io.BytesIO()

    df.to_parquet(
        buffer,
        engine="pyarrow",
        index=False
    )

    s3.put_object(
        Bucket=BUCKET,
        Key=SILVER_KEY,
        Body=buffer.getvalue(),
        ContentType="application/octet-stream"
    )

    print(f"Silver saved: s3://{BUCKET}/{SILVER_KEY}")


# ==================================================
# 6. LAMBDA HANDLER
# ==================================================

def lambda_handler(event, context):
    jobs, file_count = read_bronze()

    df = transform_jobs(jobs)

    save_silver(df)

    return {
        "statusCode": 200,
        "body": json.dumps({
            "status": "SUCCESS",
            "files_processed": file_count,
            "raw_jobs": len(jobs),
            "unique_jobs": len(df),
            "silver_key": SILVER_KEY
        })
    }
