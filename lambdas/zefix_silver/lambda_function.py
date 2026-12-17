import json
import os
import re
import urllib.parse
import boto3
import pandas as pd
import awswrangler as wr

# Bucket for the silver layer (same bucket as bronze, folder silver/)
SILVER_BUCKET = os.environ.get("SILVER_BUCKET", "hslu-dwl03-datanchill-prod")

s3 = boto3.client("s3")


def fix_encoding(text):
    """Repair umlauts that arrive mis-encoded (e.g. 'beschrÃ¤nkt' -> 'beschränkt')."""
    # Repeat up to 2 times, in case the text was mis-encoded twice
    for _ in range(2):
        if not isinstance(text, str) or "Ã" not in text:
            return text
        for codec in ("cp1252", "latin-1"):
            try:
                text = text.encode(codec).decode("utf-8")
                break
            except (UnicodeEncodeError, UnicodeDecodeError):
                continue
        else:
            return text
    return text


def clean_message(text):
    """Remove the <FT TYPE="..."> markup from the SHAB text."""
    if not isinstance(text, str):
        return text
    return re.sub(r"</?FT[^>]*>", "", text).strip()


def lambda_handler(event, context):
    # Get the bronze file that triggered this function
    record = event["Records"][0]["s3"]
    bronze_bucket = record["bucket"]["name"]
    bronze_key = urllib.parse.unquote_plus(record["object"]["key"])
    print("Reading bronze file:", bronze_key)

    obj = s3.get_object(Bucket=bronze_bucket, Key=bronze_key)
    bronze = json.loads(obj["Body"].read().decode("utf-8"))
    day = bronze["date"]

    # Flatten: one row per SHAB publication
    rows = []
    for item in bronze["results"]:
        pub = item.get("sogcPublication", {})
        comp = item.get("companyShort", {})
        legal_form = comp.get("legalForm") or {}
        mutation_keys = [m.get("key") for m in pub.get("mutationTypes", [])]
        message = fix_encoding(pub.get("message"))

        rows.append({
            "sogc_id": pub.get("sogcId"),
            "sogc_date": pub.get("sogcDate"),
            "canton": pub.get("registryOfCommerceCanton"),
            "journal_date": pub.get("registryOfCommerceJournalDate"),
            "mutation_types": ",".join(k for k in mutation_keys if k),
            "message": clean_message(message),
            "company_uid": comp.get("uid"),
            "company_name": fix_encoding(comp.get("name")),
            "ehraid": comp.get("ehraid"),
            "chid": comp.get("chid"),
            "legal_seat": fix_encoding(comp.get("legalSeat")),
            "legal_form_code": legal_form.get("uid"),
            "legal_form_de": fix_encoding((legal_form.get("name") or {}).get("de")),
            "legal_form_short_de": (legal_form.get("shortName") or {}).get("de"),
            "company_status": comp.get("status"),
            "deletion_date": comp.get("deletionDate"),
            "source_file": bronze_key,
        })

    df = pd.DataFrame(rows)

    # Data types and basic cleaning
    for col in ["sogc_date", "journal_date", "deletion_date"]:
        df[col] = pd.to_datetime(df[col], errors="coerce")
    df = df.dropna(subset=["sogc_id"]).drop_duplicates(subset=["sogc_id"])
    print("Rows after cleaning:", len(df))

    # Save as Parquet, one file per publication date (a re-run overwrites it -> no duplicates)
    silver_path = f"s3://{SILVER_BUCKET}/silver/zefix/sogc_publications/sogc_date={day}/data.parquet"
    wr.s3.to_parquet(df=df, path=silver_path)
    print("File saved to silver:", silver_path)

    return {
        "statusCode": 200,
        "body": json.dumps({"date": day, "rows": len(df), "silver_file": silver_path})
    }