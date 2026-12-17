
import json
import os
import math
import time
import hashlib
import urllib.parse
import urllib.request
import urllib.error

from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError


# ==================================================
# 1. CONFIGURATION
# ==================================================

BUCKET = "hslu-dwl03-datanchill-prod"

PREFIX = "bronze/adzuna/job_postings"

RESULTS_PER_PAGE = 50

# Retry failed API requests
MAX_RETRIES = 2

# Existing progress files
PROGRESS_KEY = (
    f"{PREFIX}/_control/"
    "ch_ingestion_progress_v4.json"
)

HASHES_KEY = (
    f"{PREFIX}/_control/"
    "ch_seen_page_hashes_v4.json"
)

# Log skipped pages
SKIPPED_KEY = (
    f"{PREFIX}/_control/"
    "ch_skipped_pages_v4.json"
)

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

            # Authentication or rate-limit errors
            if code in (401, 403, 429):

                raise RuntimeError(
                    f"API access problem: HTTP {code}"
                ) from error

            # Unavailable page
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
# 4. COMPLETE PAGE FINGERPRINT
# ==================================================

def page_fingerprint(jobs):

    job_ids = []

    for job in jobs:

        job_id = job.get("id")

        if job_id is None:

            raise ValueError(
                "A job has no ID"
            )

        job_ids.append(str(job_id))

    content = json.dumps(
        sorted(job_ids),
        separators=(",", ":")
    )

    return hashlib.sha256(
        content.encode("utf-8")
    ).hexdigest()


# ==================================================
# 5. SAVE RAW PAGE
# ==================================================

def raw_page_key(run_id, page):

    return (
        f"{PREFIX}/switzerland/"
        f"mode=INITIAL_LOAD/"
        f"run_id={run_id}/"
        f"CH/page_{page:05d}.json"
    )


def save_raw_page(
    jobs,
    api_total,
    page,
    run_id
):

    key = raw_page_key(run_id, page)

    payload = {
        "source": "Adzuna",
        "country": "Switzerland",
        "mode": "INITIAL_LOAD",
        "run_id": run_id,
        "page": page,
        "ingested_at": utc_now(),
        "api_total_available": api_total,
        "results": jobs
    }

    write_s3_json(key, payload)

    return key


# ==================================================
# 6. SAVE PROGRESS
# ==================================================

def save_progress(state):

    state["last_updated"] = utc_now()

    write_s3_json(
        PROGRESS_KEY,
        state
    )


# ==================================================
# 7. LAMBDA HANDLER
# ==================================================

def lambda_handler(event, context):

    # ----------------------------------------------
    # Load previous progress
    # ----------------------------------------------

    state = read_s3_json(
        PROGRESS_KEY,
        {
            "mode": "INITIAL_LOAD",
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
                "status": "ALREADY_COMPLETED"
            })
        }

    if state.get("mode") != "INITIAL_LOAD":

        raise ValueError(
            "Progress file is not in INITIAL_LOAD mode"
        )

    hashes_data = read_s3_json(
        HASHES_KEY,
        []
    )

    if not isinstance(hashes_data, list):

        raise ValueError(
            "Existing page hashes must be a JSON list"
        )

    seen_hashes = set(hashes_data)

    skipped_pages = read_s3_json(
        SKIPPED_KEY,
        []
    )

    if not isinstance(skipped_pages, list):

        raise ValueError(
            "Skipped pages file must be a JSON list"
        )

    page = int(state.get("page", 1))
    run_id = state.get("run_id")

    if not run_id:

        run_id = create_run_id()
        state["run_id"] = run_id

    checked_this_run = 0
    saved_pages_this_run = 0
    saved_jobs_this_run = 0
    duplicates_this_run = 0
    skipped_this_run = 0

    stop_reason = "ALL_PAGES_CHECKED"

    # Use the reported number of API pages
    reported_pages = state.get("reported_pages")

    print("===================================")
    print("ADZUNA SWITZERLAND INITIAL LOAD")
    print("===================================")

    print(f"Starting page: {page}")
    print(f"Run ID: {run_id}")

    # ----------------------------------------------
    # Main loop
    # ----------------------------------------------

    while True:

        # Stop when all reported pages are processed
        if (
            reported_pages is not None
            and page > reported_pages
        ):

            stop_reason = "ALL_PAGES_CHECKED"
            break

        print(f"\nChecking Switzerland page {page}")

        # ------------------------------------------
        # Fetch API page
        # ------------------------------------------

        try:

            data, error = fetch_page(page)

        except RuntimeError:

            state["status"] = "ACCESS_ERROR"
            save_progress(state)
            raise

        # ------------------------------------------
        # Unavailable page: log and skip
        # ------------------------------------------

        if error is not None:

            skipped_pages.append({
                "page": page,
                "reason": error,
                "skipped_at": utc_now()
            })

            write_s3_json(
                SKIPPED_KEY,
                skipped_pages
            )

            skipped_this_run += 1

            print(
                f"Page {page} unavailable: "
                f"{error}. Skipping."
            )

        else:

            # --------------------------------------
            # Validate API response
            # --------------------------------------

            jobs = data.get("results")
            api_total = data.get("count")

            if (
                not isinstance(jobs, list)
                or not isinstance(api_total, int)
                or isinstance(api_total, bool)
                or api_total < 0
            ):

                skipped_pages.append({
                    "page": page,
                    "reason": "INVALID_RESPONSE",
                    "skipped_at": utc_now()
                })

                write_s3_json(
                    SKIPPED_KEY,
                    skipped_pages
                )

                skipped_this_run += 1

                print(
                    f"Page {page}: invalid response. "
                    "Skipping."
                )

            else:

                # Determine total API pages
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

                    save_progress(state)

                # ----------------------------------
                # Check empty or incomplete pages
                # ----------------------------------

                invalid_page = (
                    len(jobs) == 0
                    or len(jobs) > RESULTS_PER_PAGE
                    or (
                        len(jobs) < RESULTS_PER_PAGE
                        and page < reported_pages
                    )
                )

                if invalid_page:

                    skipped_pages.append({
                        "page": page,
                        "reason": "EMPTY_OR_SHORT_PAGE",
                        "skipped_at": utc_now()
                    })

                    write_s3_json(
                        SKIPPED_KEY,
                        skipped_pages
                    )

                    skipped_this_run += 1

                    print(
                        f"Page {page}: empty or "
                        "incomplete. Skipping."
                    )

                else:

                    # ------------------------------
                    # Compare complete page
                    # ------------------------------

                    try:

                        fingerprint = page_fingerprint(
                            jobs
                        )

                    except ValueError:

                        fingerprint = None

                    if fingerprint is None:

                        skipped_pages.append({
                            "page": page,
                            "reason": "MISSING_JOB_ID",
                            "skipped_at": utc_now()
                        })

                        write_s3_json(
                            SKIPPED_KEY,
                            skipped_pages
                        )

                        skipped_this_run += 1

                    elif fingerprint in seen_hashes:

                        duplicates_this_run += 1

                        print(
                            f"Page {page}: DUPLICATE"
                        )

                    else:

                        # --------------------------
                        # Save unique page
                        # --------------------------

                        key = raw_page_key(
                            run_id,
                            page
                        )

                        already_saved = object_exists(
                            key
                        )

                        if not already_saved:

                            save_raw_page(
                                jobs=jobs,
                                api_total=api_total,
                                page=page,
                                run_id=run_id
                            )

                        seen_hashes.add(fingerprint)

                        write_s3_json(
                            HASHES_KEY,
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

                        print(
                            f"Page {page}: UNIQUE"
                        )

                        print(
                            f"Stored jobs this run: "
                            f"{saved_jobs_this_run}"
                        )

                        print(
                            f"S3: {key}"
                        )

        # ------------------------------------------
        # Update progress
        # ------------------------------------------

        checked_this_run += 1

        state["total_pages_checked"] = (
            state.get("total_pages_checked", 0) + 1
        )

        state["page"] = page + 1
        state["status"] = "RUNNING"

        save_progress(state)

        page += 1

    # ----------------------------------------------
    # Final status
    # ----------------------------------------------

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

    save_progress(state)

    # ----------------------------------------------
    # Summary
    # ----------------------------------------------

    summary = {
        "status": state["status"],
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

    print("\nINITIAL LOAD SUMMARY")
    print(json.dumps(summary, indent=2))

    return {
        "statusCode": 200,
        "body": json.dumps(summary)
    }
