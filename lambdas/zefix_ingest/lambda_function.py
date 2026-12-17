import base64
import json
import os
import time
import urllib.error
import urllib.request
import boto3
from datetime import datetime, timezone, date, timedelta

BUCKET = "hslu-dwl03-datanchill-prod"
PREFIX = "bronze/zefix/sogc_publications/"
PAUSE_SECONDS = 2          # pause between API calls, so we don't overload Zefix

s3 = boto3.client("s3")


def fetch_day(day):
    """Get all SOGC (SHAB) publications of one day from Zefix, with retries."""
    url = f"https://www.zefix.admin.ch/ZefixPublicREST/api/v1/sogc/bydate/{day}"
    token = base64.b64encode(
        f"{os.environ['ZEFIX_USER']}:{os.environ['ZEFIX_PASSWORD']}".encode()).decode()
    request = urllib.request.Request(url, headers={
        "Authorization": f"Basic {token}",
        "Accept": "application/json"
    })

    for attempt in range(3):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return []                      # no publications on that day
            if e.code in (429, 500, 502, 503, 504) and attempt < 2:
                wait = 30 * (attempt + 1)      # API busy -> wait 30s, then 60s
                print(f"{day}: HTTP {e.code}, retrying in {wait}s")
                time.sleep(wait)
                continue
            raise


def already_loaded(day):
    """True if a bronze file for this day already exists (so we skip it)."""
    result = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"{PREFIX}sogc_{day}_", MaxKeys=1)
    return result.get("KeyCount", 0) > 0


def save_day(day, data):
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    file_name = f"{PREFIX}sogc_{day}_{timestamp}.json"
    output_data = {"date": day, "count": len(data), "results": data}
    s3.put_object(
        Bucket=BUCKET,
        Key=file_name,
        Body=json.dumps(output_data, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json"
    )
    return file_name


def lambda_handler(event, context):
    event = event or {}

    # Which days to load?
    #   {"start": "2026-01-01", "end": "2026-01-31"}  -> initial load of a date range
    #   {"date": "2026-11-04"}                         -> one specific day
    #   {}  (daily schedule)                           -> yesterday
    if event.get("start"):
        start = date.fromisoformat(event["start"])
        end = date.fromisoformat(event.get("end") or (date.today() - timedelta(days=1)).isoformat())
        skip_existing = True
    else:
        start = end = date.fromisoformat(
            event.get("date") or (date.today() - timedelta(days=1)).isoformat())
        skip_existing = False

    loaded, skipped = [], []
    day = start
    while day <= end:
        # Stop safely before the Lambda timeout and say where to continue
        if context and context.get_remaining_time_in_millis() < 90_000:
            print("Stopping before timeout. Continue with start =", day.isoformat())
            return {"statusCode": 200, "body": json.dumps({
                "finished": False, "continue_from": day.isoformat(),
                "loaded_days": len(loaded), "skipped_days": len(skipped)})}

        d = day.isoformat()
        if day.weekday() >= 5 or (skip_existing and already_loaded(d)):
            skipped.append(d)                  # weekend or already in S3
        else:
            data = fetch_day(d)
            file_name = save_day(d, data)
            loaded.append(d)
            print(f"{d}: {len(data)} publications -> {file_name}")
            if day < end:
                time.sleep(PAUSE_SECONDS)
        day += timedelta(days=1)

    print(f"Done. Loaded {len(loaded)} days, skipped {len(skipped)} days.")
    return {"statusCode": 200, "body": json.dumps({
        "finished": True, "loaded_days": len(loaded), "skipped_days": len(skipped),
        "first_day": start.isoformat(), "last_day": end.isoformat()})}