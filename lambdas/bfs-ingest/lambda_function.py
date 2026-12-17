"""
BFS-Ingest fuer den Data Lake (Bucket hslu-dwl03-datanchill-prod).

Zwei Quellen:
  population  BFS PxWeb-API (JSON-stat), Tabelle px-x-0102010000_101
  vacancy     Swiss Stats Explorer (stats.swiss, SDMX-CSV), Datenfluss CH1.BESTA:DF_BESTA_VAC2
              (seit 12.2026; die PxWeb-Tabelle px-x-0602000000_104 wurde vom BFS eingestellt)

Pro Lauf und pro Datensatz:
  bronze/bfs/<dataset>/ingest_date=YYYY-MM-DD/<quelle>_HHMMSS.<json|csv>   Original, nie ueberschreiben
  silver/bfs/<dataset>/ingest_date=YYYY-MM-DD/data.jsonl                 flach, ein Snapshot pro Tag

Die Silver-Spalten fuer vacancy sind gleich geblieben (Athena-Tabelle und bfs_gold passen weiter):
  offene_stellen_code, offene_stellen, grossregion_code (0-7), grossregion, quartal_code (2026Q3),
  quartal, wert, quelle_tabelle
"""
import csv, io, json, os, re, itertools, urllib.request
from datetime import datetime, timezone
import boto3

s3 = boto3.client("s3")
BUCKET = os.environ.get("BUCKET", "hslu-dwl03-datanchill-prod")
SOURCE = "bfs"
PXWEB_URL = "https://www.pxweb.bfs.admin.ch/api/v1/de/{t}/{t}.px"
SDMX_CSV = "application/vnd.sdmx.data+csv;version=1.0.0;labels=both"

CANTONS = ["ZH", "BE", "LU", "UR", "SZ", "OW", "NW", "GL", "ZG", "FR", "SO", "BS", "BL",
           "SH", "AR", "AI", "SG", "GR", "AG", "TG", "TI", "VD", "VS", "NE", "GE", "JU"]

# Welche Daten geholt werden. Pro Eintrag ein Dataset = ein Ordner in bronze/bfs/ und silver/bfs/.
DATASETS = [
    {
        "dataset": "population",
        "type": "pxweb",
        "table": "px-x-0102010000_101",
        "query": [
            {"code": "Kanton (-) / Bezirk (>>) / Gemeinde (......)",
             "selection": {"filter": "item", "values": ["8100"] + CANTONS}},
            {"code": "Bevölkerungstyp", "selection": {"filter": "item", "values": ["1"]}},
            {"code": "Jahr", "selection": {"filter": "all", "values": ["*"]}},
        ],
    },
    {
        "dataset": "vacancy",
        "type": "sdmx",
        "table": "DF_BESTA_VAC2",
        # ..Q = alle Grossregionen, alle Indikatoren, vierteljaehrlich; flach (AllDimensions)
        "url": ("https://disseminate.stats.swiss/rest/data/CH1.BESTA,DF_BESTA_VAC2,1.0.0/..Q"
                "?dimensionAtObservation=AllDimensions"),
    },
]

# Lange BFS-Variablennamen -> kurze Spaltennamen
RENAME = {"Kanton (-) / Bezirk (>>) / Gemeinde (......)": "region"}


# ---------------------------------------------------------------- PxWeb (Bevoelkerung)
def to_column_name(dimension):
    """Macht aus einem BFS-Variablennamen einen sauberen Spaltennamen (z.B. 'Bevölkerungstyp' -> 'bevoelkerungstyp')."""
    if dimension in RENAME:
        return RENAME[dimension]
    name = dimension.lower()
    for umlaut, replacement in (("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("é", "e"), ("è", "e")):
        name = name.replace(umlaut, replacement)
    return re.sub(r"[^a-z0-9]+", "_", name).strip("_")


def get_region_level(code, label):
    """Erkennt anhand des BFS-Labels, ob es sich um Schweiz, Kanton, Bezirk oder Gemeinde handelt."""
    if code == "8100":
        return "Schweiz"
    if label.startswith("......"):
        return "Gemeinde"
    if label.startswith(">>"):
        return "Bezirk"
    if label.startswith("-"):
        return "Kanton"
    return "Andere"


def flatten_jsonstat(raw_bytes, table):
    """Wandelt JSON-stat (Datenwuerfel) in flache Zeilen um: eine Zeile pro Wert."""
    data = json.loads(raw_bytes.decode("utf-8-sig"))["dataset"]
    dimensions = data["dimension"]
    dimension_ids = dimensions["id"]

    axes = []
    for dim in dimension_ids:
        category = dimensions[dim]["category"]
        index = category["index"]
        codes = sorted(index, key=index.get) if isinstance(index, dict) else list(index)
        labels = category.get("label", {})
        axes.append([(code, labels.get(code, code)) for code in codes])

    cell_count = 1
    for axis in axes:
        cell_count *= len(axis)
    values = data["value"]
    if isinstance(values, dict):  # "sparse"-Variante: nur vorhandene Werte
        values = [values.get(str(i)) for i in range(cell_count)]

    column_names = [to_column_name(dim) for dim in dimension_ids]
    for combination, value in zip(itertools.product(*axes), values):
        row = {}
        for name, (code, label) in zip(column_names, combination):
            row[name + "_code"] = code
            row[name] = label.lstrip("-> .")
            if name == "region":
                row["region_ebene"] = get_region_level(code, label)
        row["wert"] = value
        row["quelle_tabelle"] = table
        yield row


def fetch_pxweb(config):
    request_body = {"query": config["query"], "response": {"format": "json-stat"}}
    request = urllib.request.Request(
        PXWEB_URL.format(t=config["table"]),
        data=json.dumps(request_body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        body = response.read()
    return body, "json", "application/json", list(flatten_jsonstat(body, config["table"]))


# ---------------------------------------------------------------- SDMX (offene Stellen)
def split_code_label(cell):
    """'CH01: Région lémanique' -> ('CH01', 'Région lémanique')"""
    code, _, label = cell.partition(": ")
    return code.strip(), (label or code).strip()


def region_nr(code):
    """SDMX-Regionscode -> unsere grossregion_nr: CH -> 0 (Schweiz), CH01 -> 1 ... CH07 -> 7."""
    digits = code[2:] if code.upper().startswith("CH") else ""
    nr = int(digits) if digits.isdigit() else (0 if digits == "" else -1)
    if not 0 <= nr <= 7:
        raise ValueError(f"Unbekannter Regionscode im SDMX-CSV: {code!r}")
    return nr


def flatten_sdmx_csv(raw_bytes, table):
    """SDMX-CSV (eine Zeile pro Beobachtung) -> Silver-Zeilen im bisherigen Format."""
    reader = csv.reader(io.StringIO(raw_bytes.decode("utf-8-sig")))
    header = [h.split(":")[0].strip() for h in next(reader)]   # 'REGION: Major region' -> 'REGION'
    col = {name: i for i, name in enumerate(header)}
    for needed in ("REGION", "INDICATOR_VAC", "TIME_PERIOD", "OBS_VALUE"):
        if needed not in col:
            raise ValueError(f"Spalte {needed} fehlt im SDMX-CSV, Kopfzeile: {header}")

    for rec in reader:
        if not rec:
            continue
        reg_code, reg_label = split_code_label(rec[col["REGION"]])
        ind_code, ind_label = split_code_label(rec[col["INDICATOR_VAC"]])
        period = rec[col["TIME_PERIOD"]].strip()                  # '2026-Q3'
        value = rec[col["OBS_VALUE"]].strip()
        yield {
            "offene_stellen_code": ind_code,                       # z.B. VAC_NBR
            "offene_stellen": ind_label,
            "grossregion_code": str(region_nr(reg_code)),          # '0'..'7' wie bisher
            "grossregion": reg_label,
            "quartal_code": period.replace("-", ""),               # '2026Q3' wie bisher
            "quartal": period,
            "wert": float(value) if value else None,
            "quelle_tabelle": table,
        }


def fetch_sdmx(config):
    request = urllib.request.Request(config["url"], headers={"Accept": SDMX_CSV})
    with urllib.request.urlopen(request, timeout=120) as response:
        body = response.read()
    return body, "csv", "text/csv", list(flatten_sdmx_csv(body, config["table"]))


FETCHERS = {"pxweb": fetch_pxweb, "sdmx": fetch_sdmx}


# ---------------------------------------------------------------- speichern
def fetch_and_store(config, now):
    """Holt einen Datensatz, speichert das Original in bronze/ und die flache Version in silver/."""
    table, dataset = config["table"], config["dataset"]
    body, ext, content_type, rows = FETCHERS[config["type"]](config)
    if not rows:
        raise ValueError("Antwort enthaelt keine Datenzeilen")

    day = f"{now:%Y-%m-%d}"

    # Bronze: nie ueberschreiben (Uhrzeit im Dateinamen)
    bronze_key = f"bronze/{SOURCE}/{dataset}/ingest_date={day}/{table}_{now:%H%M%S}.{ext}"
    s3.put_object(Bucket=BUCKET, Key=bronze_key, Body=body, ContentType=content_type)

    # Silver: ein Snapshot pro Tag (gleicher Tag -> ueberschreiben, keine Duplikate)
    jsonl = "\n".join(json.dumps(row, ensure_ascii=False) for row in rows)
    silver_key = f"silver/{SOURCE}/{dataset}/ingest_date={day}/data.jsonl"
    s3.put_object(Bucket=BUCKET, Key=silver_key, Body=jsonl.encode("utf-8"),
                  ContentType="application/x-ndjson")

    return {"dataset": dataset, "rows": len(rows),
            "bronze_key": bronze_key, "silver_key": silver_key}


def lambda_handler(event, context):
    """Einstiegspunkt. Optional nur bestimmte Datasets laden: Test-Event {"datasets": ["vacancy"]}"""
    selected = (event or {}).get("datasets")
    now = datetime.now(timezone.utc)
    results = []
    for config in DATASETS:
        if selected and config["dataset"] not in selected:
            continue
        try:
            results.append(fetch_and_store(config, now))
        except Exception as error:  # Fehler bei einem Datensatz stoppt die anderen nicht
            results.append({"dataset": config["dataset"], "error": str(error)})
    if any("error" in r for r in results):
        # Erst alles speichern, was geklappt hat, dann Fehler melden -> CloudWatch-Alarm
        raise RuntimeError(json.dumps(results, ensure_ascii=False))
    return {"status": "ok", "results": results}
