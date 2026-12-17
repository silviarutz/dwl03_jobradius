"""
DWL03 - Zefix: silver (S3, Parquet) -> gold (RDS PostgreSQL, star schema)

Daily:        triggered by S3 when a new file lands in silver/zefix/sogc_publications/
Initial load: test event {"initial_load": true}
              -> loads all silver files that are not loaded yet, oldest first.
              If it stops before the Lambda timeout, run it again; it continues.

Load order per file: dim_legal_form -> dim_company -> fact_register_event
Every loaded file is recorded in gold.load_log, so no file is loaded twice.

Environment variables: ENDPOINT, DB_NAME, USERNAME, PASSWORD
Layer: AWSSDKPandas-Python312 (contains pandas, awswrangler and pg8000)
"""
import json
import os
import ssl
import urllib.parse

import awswrangler as wr
import pandas as pd
import pg8000.native

BUCKET = "hslu-dwl03-datanchill-prod"
SILVER_PREFIX = "silver/zefix/sogc_publications/"
VALID_CANTONS = {"ZH", "BE", "LU", "UR", "SZ", "OW", "NW", "GL", "ZG", "FR", "SO", "BS", "BL",
                 "SH", "AR", "AI", "SG", "GR", "AG", "TG", "TI", "VD", "VS", "NE", "GE", "JU"}


# ---------------------------------------------------------------- database
def connect():
    # SSL is required by RDS. Certificate check is skipped for simplicity (student project).
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return pg8000.native.Connection(
        host=os.environ["ENDPOINT"], database=os.environ["DB_NAME"],
        user=os.environ["USERNAME"], password=os.environ["PASSWORD"],
        port=5432, ssl_context=ctx, timeout=30)


def upsert(con, table, df, key, update_cols=None, where=None, batch=500):
    """Insert rows in batches. On key conflict: update update_cols, or do nothing."""
    if df.empty:
        return
    cols = list(df.columns)
    if update_cols:
        sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
        conflict = f"ON CONFLICT ({key}) DO UPDATE SET {sets}" + (f" WHERE {where}" if where else "")
    else:
        conflict = f"ON CONFLICT ({key}) DO NOTHING"

    records = df.to_dict("records")
    for start in range(0, len(records), batch):
        chunk = records[start:start + batch]
        params, values = {}, []
        for i, row in enumerate(chunk):
            names = []
            for c in cols:
                p = f"{c}_{i}"
                params[p] = row[c]
                names.append(f":{p}")
            values.append("(" + ", ".join(names) + ")")
        con.run(f"INSERT INTO {table} ({', '.join(cols)}) VALUES {', '.join(values)} {conflict}",
                **params)


def to_python(df):
    """pandas/numpy types -> plain Python types (pg8000 needs those), NaN/NaT -> None."""
    df = df.astype(object).where(df.notna(), None)
    return df


# ---------------------------------------------------------------- transform one file
def load_file(con, path):
    df = wr.s3.read_parquet(path)
    if df.empty:
        print(f"{path}: empty file (no publications that day)")
        return 0

    df = df.sort_values("sogc_id")
    df["canton_code"] = df["canton"].where(df["canton"].isin(VALID_CANTONS), "XX")
    df["sogc_day"] = pd.to_datetime(df["sogc_date"]).dt.date
    df["deletion_day"] = pd.to_datetime(df["deletion_date"]).dt.date
    df["date_key"] = pd.to_datetime(df["sogc_date"]).dt.strftime("%Y%m%d").astype(int)
    types = df["mutation_types"].fillna("").str.split(",")

    def flag(test):
        return types.apply(lambda keys: int(any(test(k) for k in keys)))

    # 1) dim_legal_form: add new legal forms only
    legal = (df[["legal_form_code", "legal_form_de", "legal_form_short_de"]]
             .dropna(subset=["legal_form_code"]).drop_duplicates("legal_form_code"))
    upsert(con, "gold.dim_legal_form", to_python(legal), "legal_form_code")

    # 2) dim_company: newest state per company (SCD Type 1).
    #    Only overwrite if the publication is not older than what is stored.
    comp = (df.drop_duplicates("company_uid", keep="last")
              .rename(columns={"sogc_day": "last_sogc_date", "deletion_day": "deletion_date_d"}))
    comp = comp[["company_uid", "company_name", "ehraid", "chid", "legal_seat", "canton_code",
                 "legal_form_code", "company_status", "deletion_date_d", "last_sogc_date"]]
    comp = comp.rename(columns={"deletion_date_d": "deletion_date"})
    update_cols = ["company_name", "ehraid", "chid", "legal_seat", "canton_code", "legal_form_code",
                   "company_status", "deletion_date", "last_sogc_date"]
    upsert(con, "gold.dim_company", to_python(comp), "company_uid", update_cols,
           where="gold.dim_company.last_sogc_date IS NULL "
                 "OR EXCLUDED.last_sogc_date >= gold.dim_company.last_sogc_date")

    # 3) fact_register_event: one row per publication, flags 1/0
    fact = pd.DataFrame({
        "sogc_id": df["sogc_id"],
        "date_key": df["date_key"],
        "company_uid": df["company_uid"],
        "canton_code": df["canton_code"],
        "legal_form_code": df["legal_form_code"],
        "is_new_registration": flag(lambda k: k == "status.neu"),
        "is_deletion": flag(lambda k: k == "status.loeschung"),
        "is_dissolution": flag(lambda k: k.startswith("status.aufl")),
        "is_bankruptcy": flag(lambda k: k == "status.aufl.konk"),
        "is_name_change": flag(lambda k: k == "firmenaenderung"),
        "is_purpose_change": flag(lambda k: k == "zweckaenderung"),
        "is_address_change": flag(lambda k: k == "adressaenderung"),
        "is_management_change": flag(lambda k: k == "aenderungorgane"),
        "mutation_types": df["mutation_types"],
        "message": df["message"],
    })
    upsert(con, "gold.fact_register_event", to_python(fact), "sogc_id")
    return len(fact)


# ---------------------------------------------------------------- handler
def lambda_handler(event, context):
    event = event or {}
    con = connect()
    con.run("""CREATE TABLE IF NOT EXISTS gold.load_log (
                   source_file TEXT PRIMARY KEY,
                   rows_loaded INTEGER,
                   loaded_at   TIMESTAMP DEFAULT now())""")

    if event.get("initial_load"):
        # all silver files, oldest date first (the folder names contain the date)
        files = sorted(wr.s3.list_objects(f"s3://{BUCKET}/{SILVER_PREFIX}", suffix=".parquet"))
        done = {r[0] for r in con.run("SELECT source_file FROM gold.load_log")}
        files = [f for f in files if f not in done]
        print(f"Initial load: {len(files)} files to load")
    else:
        rec = event["Records"][0]["s3"]
        key = urllib.parse.unquote_plus(rec["object"]["key"])
        files = [f"s3://{rec['bucket']['name']}/{key}"]

    loaded = 0
    for i, path in enumerate(files):
        if context and context.get_remaining_time_in_millis() < 60_000:
            con.close()
            msg = {"finished": False, "loaded_files": loaded, "remaining_files": len(files) - i}
            print("Stopping before timeout, run again to continue:", msg)
            return {"statusCode": 200, "body": json.dumps(msg)}

        rows = load_file(con, path)
        con.run("""INSERT INTO gold.load_log (source_file, rows_loaded) VALUES (:f, :n)
                   ON CONFLICT (source_file) DO UPDATE
                   SET rows_loaded = EXCLUDED.rows_loaded, loaded_at = now()""", f=path, n=rows)
        loaded += 1
        print(f"{path}: {rows} rows")

    counts = {t: con.run(f"SELECT COUNT(*) FROM gold.{t}")[0][0]
              for t in ["dim_company", "dim_legal_form", "fact_register_event"]}
    con.close()
    result = {"finished": True, "loaded_files": loaded, "table_rows": counts}
    print(json.dumps(result))
    return {"statusCode": 200, "body": json.dumps(result)}
