"""
DWL03 - BFS: silver (S3, JSONL) -> gold (RDS PostgreSQL, star schema)

Daily:        triggered by S3 when bfs-ingest writes
              silver/bfs/<population|vacancy>/ingest_date=YYYY-MM-DD/data.jsonl
Initial load: test event {"initial_load": true}
              -> loads the newest silver snapshot of each dataset.

Vacancy silver files up to 11.2026 come from PxWeb (measure codes 1/2/3), from 12.2026 from
stats.swiss SDMX (codes VAC_*, incl. seasonally adjusted -> columns *_sa).
Each BFS silver file is a full snapshot of the table. Rows are therefore upserted
(ON CONFLICT DO UPDATE): revised BFS figures overwrite the old values.
Only years >= MIN_YEAR are loaded (gold.dim_date covers 2020-2030);
the full history stays in silver / Athena.
Every loaded file is recorded in gold.load_log.

Environment variables: ENDPOINT, DB_NAME, USERNAME, PASSWORD
Layer: AWSSDKPandas-Python312 (contains pandas, awswrangler and pg8000)
"""
import json
import os
import ssl
import urllib.parse

import awswrangler as wr
import boto3
import pandas as pd
import pg8000.native

BUCKET = "hslu-dwl03-datanchill-prod"
SILVER_PREFIX = "silver/bfs/"
MIN_YEAR = 2020
VALID_CANTONS = {"ZH", "BE", "LU", "UR", "SZ", "OW", "NW", "GL", "ZG", "FR", "SO", "BS", "BL",
                 "SH", "AR", "AI", "SG", "GR", "AG", "TG", "TI", "VD", "VS", "NE", "GE", "JU"}
# Measures in gold.fact_vacancy. Silver snapshots up to 11.2026 (PxWeb) use the codes 1/2/3,
# snapshots from 12.2026 (stats.swiss SDMX) use VAC_* codes, incl. seasonally adjusted values.
MEASURE_COLUMNS = ["vacancies", "vacancy_index", "vacancy_rate",
                   "vacancies_sa", "vacancy_index_sa", "vacancy_rate_sa"]
OLD_MEASURES = {"1": "vacancies", "2": "vacancy_index", "3": "vacancy_rate"}


def measure_column(code):
    """Measure code -> column, e.g. '1' -> vacancies, 'VAC_RATE_SEASADJ' -> vacancy_rate_sa."""
    if code in OLD_MEASURES:
        return OLD_MEASURES[code]
    c = str(code).upper()
    if not c.startswith("VAC_"):
        return None
    base = "vacancy_rate" if "RATE" in c else "vacancy_index" if "INDEX" in c else "vacancies"
    return base + ("_sa" if "SEASADJ" in c else "")

s3 = boto3.client("s3")


# ---------------------------------------------------------------- database (as in zefix_gold)
def connect():
    # SSL is required by RDS. Certificate check is skipped for simplicity (student project).
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return pg8000.native.Connection(
        host=os.environ["ENDPOINT"], database=os.environ["DB_NAME"],
        user=os.environ["USERNAME"], password=os.environ["PASSWORD"],
        port=5432, ssl_context=ctx, timeout=30)


def upsert(con, table, df, key, update_cols=None, batch=500):
    """Insert rows in batches. On key conflict: update update_cols, or do nothing."""
    if df.empty:
        return
    cols = list(df.columns)
    if update_cols:
        conflict = f"ON CONFLICT ({key}) DO UPDATE SET " + ", ".join(
            f"{c} = EXCLUDED.{c}" for c in update_cols)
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
    """pandas/numpy types -> plain Python types (pg8000 needs those), NaN -> None."""
    return df.astype(object).where(df.notna(), None)


# ---------------------------------------------------------------- read silver
def read_jsonl(path):
    """Reads a silver JSONL file. Codes stay strings ('0', 'ZH', '2026Q2')."""
    bucket, key = path.removeprefix("s3://").split("/", 1)
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    return pd.DataFrame([json.loads(line) for line in body.splitlines() if line.strip()])


# ---------------------------------------------------------------- transform one file
def load_vacancy(con, path):
    """Long format (one row per measure) -> one row per major region and quarter."""
    df = read_jsonl(path)
    df["year"] = df["quartal_code"].str[:4].astype(int)
    df["quarter"] = df["quartal_code"].str[-1].astype(int)
    df = df[df["year"] >= MIN_YEAR].copy()
    df["measure"] = df["offene_stellen_code"].map(measure_column)
    df = df.dropna(subset=["measure"])

    fact = (df.pivot_table(index=["year", "quarter", "grossregion_code"], columns="measure",
                           values="wert", aggfunc="first")
              .reset_index())
    # Only measures this file actually delivers: an older snapshot without seasonally
    # adjusted values must not overwrite them with NULL.
    present = [c for c in MEASURE_COLUMNS if c in fact.columns and fact[c].notna().any()]

    fact["grossregion_nr"] = fact["grossregion_code"].astype(int)
    fact["date_key"] = fact["year"] * 10000 + ((fact["quarter"] - 1) * 3 + 1) * 100 + 1
    fact["source_table"] = df["quelle_tabelle"].iloc[0]
    fact["source_file"] = path
    fact = fact[["date_key", "grossregion_nr", "year", "quarter"] + present
                + ["source_table", "source_file"]]

    upsert(con, "gold.fact_vacancy", to_python(fact), "date_key, grossregion_nr",
           update_cols=present + ["source_table", "source_file", "loaded_at"])
    return len(fact)


def load_population(con, path):
    """Cantons only (the Swiss total 8100 can be summed up in the warehouse)."""
    df = read_jsonl(path)
    df = df[df["region_code"].isin(VALID_CANTONS) & df["wert"].notna()].copy()
    df["year"] = df["jahr"].astype(int)
    df = df[df["year"] >= MIN_YEAR]

    fact = pd.DataFrame({
        "date_key": df["year"] * 10000 + 1231,          # reference date 31 December
        "canton_code": df["region_code"],
        "year": df["year"],
        "population": df["wert"].round().astype(int),
        "source_table": df["quelle_tabelle"],
        "source_file": path,
    })
    upsert(con, "gold.fact_population", to_python(fact), "date_key, canton_code",
           update_cols=["population", "source_table", "source_file", "loaded_at"])
    return len(fact)


LOADERS = {"population": load_population, "vacancy": load_vacancy}


def dataset_of(path):
    """s3://bucket/silver/bfs/vacancy/ingest_date=.../data.jsonl -> 'vacancy'"""
    return path.split(SILVER_PREFIX, 1)[-1].split("/", 1)[0]


# ---------------------------------------------------------------- handler
def lambda_handler(event, context):
    event = event or {}

    if event.get("initial_load"):
        # newest snapshot per dataset (folder names contain the date, so sorting works)
        files = []
        for dataset in LOADERS:
            found = sorted(wr.s3.list_objects(f"s3://{BUCKET}/{SILVER_PREFIX}{dataset}/",
                                              suffix=".jsonl"))
            if found:
                files.append(found[-1])
    else:
        files = [f"s3://{r['s3']['bucket']['name']}/{urllib.parse.unquote_plus(r['s3']['object']['key'])}"
                 for r in event["Records"]]

    con = connect()
    loaded = {}
    for path in files:
        dataset = dataset_of(path)
        if dataset not in LOADERS:
            print(f"{path}: skipped, unknown dataset '{dataset}'")
            continue
        rows = LOADERS[dataset](con, path)
        con.run("""INSERT INTO gold.load_log (source_file, rows_loaded) VALUES (:f, :n)
                   ON CONFLICT (source_file) DO UPDATE
                   SET rows_loaded = EXCLUDED.rows_loaded, loaded_at = now()""", f=path, n=rows)
        loaded[path] = rows
        print(f"{path}: {rows} rows")

    counts = {t: con.run(f"SELECT COUNT(*) FROM gold.{t}")[0][0]
              for t in ["fact_vacancy", "fact_population"]}
    con.close()
    result = {"finished": True, "loaded_files": loaded, "table_rows": counts}
    print(json.dumps(result))
    return {"statusCode": 200, "body": json.dumps(result)}
