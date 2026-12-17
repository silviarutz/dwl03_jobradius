
import json
import os
import math
import time
import hashlib
import urllib.parse
import urllib.request
import urllib.error

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import boto3
from botocore.exceptions import ClientError


# ==================================================
# 1. CONFIGURATION
# ==================================================

BUCKET = "hslu-dwl03-datanchill-prod"
PREFIX = "bronze/adzuna/job_postings"

RESULTS_PER_PAGE = 50
MAX_RETRIES = 2

# Stop 60 seconds before Lambda timeout
MIN_REMAINING_MS = 60000

s3 = boto3.client("s3")


# ==================================================
# 2. HELPERS
# ==================================================

def utc_now():
    return datetime.now(timezone.utc).isoformat()


def create_run_id():
    return datetime.now(timezone.utc).strftime(
        "%Y%m%d_%H%M%S_%f"
    )


def current_week():
    now = datetime.now(
        ZoneInfo("Europe/Zurich")
    )
    year, week, _ = now.isocalendar()
    return f"{year}-W{week:02d}"


def read_s3_json(key, default):
    try:
        response = s3.get_object(
            Bucket=BUCKET,
            Key=key
        )
        return json.loads(
            response["Body"].read().decode("utf-8")
        )
    except ClientError as error:
        code = error.response["Error"]["Code"]
        if code in ("NoSuchKey", "404", "NotFound"):
            return default
        raise


def write_s3_json(key, data):
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(
            data,
            ensure_ascii=False,
            indent=2
        ).encode("utf-8"),
        ContentType="application/json"
    )


def object_exists(key):
    try:
        s3.head_object(
            Bucket=BUCKET,
            Key=key
        )
        return True
    except ClientError as error:
        code = error.response["Error"]["Code"]
        if code in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


# ==================================================
# 3. FETCH ADZUNA SWITZERLAND
# ==================================================

def fetch_page(page):

    params = urllib.parse.urlencode({
        "app_id": os.environ["ADZUNA_APP_ID"],
        "app_key": os.environ["ADZUNA_APP_KEY"],
        "results_per_page": RESULTS_PER_PAGE
    })

    url = (
        "https://api.adzuna.com/v1/api/jobs/ch/"
        f"search/{page}?{params}"
    )

    request = urllib.request.Request(url)

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            with urllib.request.urlopen(
                request,
                timeout=12
            ) as response:
                data = json.loads(
                    response.read().decode("utf-8")
                )
                return data, None

        except urllib.error.HTTPError as error:
            code = error.code

            if code in (401, 403, 429):
                raise RuntimeError(
                    f"API access problem: HTTP {code}"
                ) from error

            if 400 <= code < 500:
                return None, f"HTTP_{code}"

            if attempt == MAX_RETRIES:
                return None, f"HTTP_{code}"

        except (
            urllib.error.URLError,
            TimeoutError,
            json.JSONDecodeError
        ) as error:
            if attempt == MAX_RETRIES:
                return None, type(error).__name__

        if attempt < MAX_RETRIES:
            time.sleep(2)

    return None, "UNKNOWN_ERROR"


# ==================================================
# 4. PAGE FINGERPRINT
# ==================================================

def page_fingerprint(jobs):

    job_ids = []

    for job in jobs:
        job_id = job.get("id")

        if job_id is None:
            raise ValueError("A job has no ID")

        job_ids.append(str(job_id))

    content = json.dumps(
        sorted(job_ids),
        separators=(",", ":")
    )

    return hashlib.sha256(
        content.encode("utf-8")
    ).hexdigest()


# ==================================================
# 5. WEEKLY S3 PATHS
# ==================================================

def control_keys(week_id):

    base = (
        f"{PREFIX}/_control/"
        f"weekly/week={week_id}"
    )

    return (
        f"{base}/progress.json",
        f"{base}/page_hashes.json",
        f"{base}/skipped_pages.json"
    )


def raw_page_key(week_id, run_id, page):

    return (
        f"{PREFIX}/switzerland/"
        f"mode=WEEKLY_LOAD/"
        f"week={week_id}/"
        f"run_id={run_id}/"
        f"CH/page_{page:05d}.json"
    )


def save_raw_page(
    jobs, api_total, page, week_id, run_id
):

    key = raw_page_key(
        week_id, run_id, page
    )

    payload = {
        "source": "Adzuna",
        "country": "Switzerland",
        "mode": "WEEKLY_LOAD",
        "week": week_id,
        "run_id": run_id,
        "page": page,
        "ingested_at": utc_now(),
        "api_total_available": api_total,
        "results": jobs
    }

    write_s3_json(key, payload)
    return key


def save_progress(key, state):

    state["last_updated"] = utc_now()
    write_s3_json(key, state)


# ==================================================
# 6. LAMBDA HANDLER
# ==================================================

def lambda_handler(event, context):

    event = event or {}

    # Use original week during continuation
    week_id = event.get("week") or current_week()

    progress_key, hashes_key, skipped_key = (
        control_keys(week_id)
    )

        # Continuation must use an existing weekly run
    if event.get("resume_only") is True:

        if not object_exists(progress_key):

            return {
                "statusCode": 200,
                "body": json.dumps({
                    "status": "NO_WEEKLY_RUN_TO_RESUME",
                    "week": week_id
                })
            }

    state = read_s3_json(
        progress_key,
        {
            "mode": "WEEKLY_LOAD",
            "week": week_id,
            "run_id": create_run_id(),
            "page": 1,
            "total_pages_checked": 0,
            "total_unique_pages": 0,
            "total_jobs_stored": 0,
            "status": "RUNNING"
        }
    )

    if state.get("status") in (
        "COMPLETED",
        "COMPLETED_WITH_SKIPPED_PAGES"
    ):
        return {
            "statusCode": 200,
            "body": json.dumps({
                "status": "ALREADY_COMPLETED",
                "week": week_id
            })
        }

    if state.get("mode") != "WEEKLY_LOAD":
        raise ValueError("Invalid progress mode")

    hashes_data = read_s3_json(
        hashes_key, []
    )

    skipped_pages = read_s3_json(
        skipped_key, []
    )

    if not isinstance(hashes_data, list):
        raise ValueError("Invalid hashes file")

    if not isinstance(skipped_pages, list):
        raise ValueError("Invalid skipped pages file")

    seen_hashes = set(hashes_data)

    page = int(state["page"])
    run_id = state["run_id"]

    reported_pages = state.get("reported_pages")

    checked_this_run = 0
    saved_pages_this_run = 0
    saved_jobs_this_run = 0
    duplicates_this_run = 0
    skipped_this_run = 0

    stop_reason = "ALL_PAGES_CHECKED"

    print("===================================")
    print("ADZUNA SWITZERLAND WEEKLY LOAD")
    print("===================================")
    print(f"Week: {week_id}")
    print(f"Run ID: {run_id}")
    print(f"Starting page: {page}")

    # ==============================================
    # MAIN LOOP
    # ==============================================

    while True:

        if (
            reported_pages is not None
            and page > reported_pages
        ):
            stop_reason = "ALL_PAGES_CHECKED"
            break

        if (
            context is not None
            and context.get_remaining_time_in_millis()
            < MIN_REMAINING_MS
        ):
            stop_reason = "TIME_LIMIT"
            break

        print(f"\nChecking Switzerland page {page}")

        try:
            data, error = fetch_page(page)

        except RuntimeError:
            state["status"] = "ACCESS_ERROR"
            save_progress(progress_key, state)
            raise

        skip_reason = None

        if error is not None:
            skip_reason = error

        else:
            if not isinstance(data, dict):
                skip_reason = "INVALID_RESPONSE"

            else:
                jobs = data.get("results")
                api_total = data.get("count")

                if (
                    not isinstance(jobs, list)
                    or not isinstance(api_total, int)
                    or isinstance(api_total, bool)
                    or api_total < 0
                ):
                    skip_reason = "INVALID_RESPONSE"

                else:

                    if reported_pages is None:

                        reported_pages = math.ceil(
                            api_total / RESULTS_PER_PAGE
                        )

                        state["reported_pages"] = (
                            reported_pages
                        )

                        state["api_total_switzerland"] = (
                            api_total
                        )

                        save_progress(progress_key, state)

                    invalid_page = (
                        len(jobs) == 0
                        or len(jobs) > RESULTS_PER_PAGE
                        or (
                            len(jobs) < RESULTS_PER_PAGE
                            and page < reported_pages
                        )
                    )

                    if invalid_page:
                        skip_reason = "EMPTY_OR_SHORT_PAGE"

                    else:
                        try:
                            fingerprint = page_fingerprint(
                                jobs
                            )
                        except (ValueError, AttributeError):
                            fingerprint = None

                        if fingerprint is None:
                            skip_reason = "MISSING_JOB_ID"

                        elif fingerprint in seen_hashes:

                            duplicates_this_run += 1

                            print(
                                f"Page {page}: DUPLICATE"
                            )

                        else:

                            key = raw_page_key(
                                week_id, run_id, page
                            )

                            already_saved = object_exists(
                                key
                            )

                            if not already_saved:
                                save_raw_page(
                                    jobs,
                                    api_total,
                                    page,
                                    week_id,
                                    run_id
                                )

                            seen_hashes.add(fingerprint)

                            write_s3_json(
                                hashes_key,
                                sorted(seen_hashes)
                            )

                            if not already_saved:

                                saved_pages_this_run += 1
                                saved_jobs_this_run += len(jobs)

                                state["total_unique_pages"] = (
                                    state.get(
                                        "total_unique_pages", 0
                                    ) + 1
                                )

                                state["total_jobs_stored"] = (
                                    state.get(
                                        "total_jobs_stored", 0
                                    ) + len(jobs)
                                )

                            print(f"Page {page}: UNIQUE")
                            print(f"S3: {key}")

        # ==========================================
        # LOG SKIPPED PAGES
        # ==========================================

        if skip_reason is not None:

            skipped_pages.append({
                "page": page,
                "reason": skip_reason,
                "skipped_at": utc_now()
            })

            write_s3_json(
                skipped_key,
                skipped_pages
            )

            skipped_this_run += 1

            print(
                f"Page {page}: SKIPPED "
                f"({skip_reason})"
            )

        # ==========================================
        # UPDATE PROGRESS
        # ==========================================

        checked_this_run += 1

        state["total_pages_checked"] = (
            state.get("total_pages_checked", 0) + 1
        )

        state["page"] = page + 1
        state["status"] = "RUNNING"

        save_progress(progress_key, state)

        page += 1

    # ==============================================
    # FINAL STATUS
    # ==============================================

    if stop_reason == "ALL_PAGES_CHECKED":

        if skipped_pages:
            state["status"] = (
                "COMPLETED_WITH_SKIPPED_PAGES"
            )
        else:
            state["status"] = "COMPLETED"

        state["completed_at"] = utc_now()

    else:
        state["status"] = "RUNNING"

    state["last_stop_reason"] = stop_reason
    save_progress(progress_key, state)


    # Create completion signal for Silver
    if state["status"] in (
        "COMPLETED",
        "COMPLETED_WITH_SKIPPED_PAGES"
    ):
        completed_key = (
            f"{PREFIX}/_control/"
            f"weekly/week={week_id}/completed.json"
        )

        completion_data = {
            "mode": "WEEKLY_LOAD",
            "week": week_id,
            "run_id": run_id,
            "status": state["status"],
            "completed_at": state["completed_at"],
            "total_unique_pages": state["total_unique_pages"],
            "total_jobs_stored": state["total_jobs_stored"],
            "total_skipped_pages": len(skipped_pages)
        }

        if not object_exists(completed_key):
            write_s3_json(completed_key, completion_data)

            print(
                f"Weekly completion signal saved: "
                f"s3://{BUCKET}/{completed_key}"
            )

    summary = {
        "status": state["status"],
        "week": week_id,
        "stop_reason": stop_reason,
        "pages_checked_this_run": checked_this_run,
        "pages_saved_this_run": saved_pages_this_run,
        "duplicate_pages_this_run": duplicates_this_run,
        "skipped_pages_this_run": skipped_this_run,
        "jobs_saved_this_run": saved_jobs_this_run,
        "total_pages_checked": state.get(
            "total_pages_checked", 0
        ),
        "total_unique_pages": state.get(
            "total_unique_pages", 0
        ),
        "total_jobs_stored": state.get(
            "total_jobs_stored", 0
        ),
        "total_skipped_pages": len(skipped_pages),
        "next_page": state["page"],
        "reported_pages": reported_pages,
        "api_total_switzerland": state.get(
            "api_total_switzerland"
        )
    }

    print("\nWEEKLY LOAD SUMMARY")
    print(json.dumps(summary, indent=2))

    return {
        "statusCode": 200,
        "body": json.dumps(summary)
    }