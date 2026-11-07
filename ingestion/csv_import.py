"""
AWS Lambda: Ingest OurAirports-Daten (airports.csv, countries.csv) in einen S3 Data Lake.

Quelle: https://github.com/davidmegginson/ourairports-data
Ziel:   s3://<TARGET_BUCKET>/<TARGET_PREFIX>/<dataset>/ingest_date=YYYY-MM-DD/<dataset>.csv

Umgebungsvariablen:
  TARGET_BUCKET    (Pflicht)  Name des S3-Buckets
  TARGET_PREFIX    (optional) Default: "raw/ourairports"
  DATASETS         (optional) Default: "airports,countries"
  SOURCE_BASE_URL  (optional) Default: raw.githubusercontent.com/.../main

Keine externen Abhaengigkeiten noetig (nur Standardbibliothek + boto3 aus der Lambda-Runtime).
"""

import csv
import hashlib
import io
import json
import logging
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

SOURCE_BASE_URL = os.environ.get(
    "SOURCE_BASE_URL",
    "https://raw.githubusercontent.com/davidmegginson/ourairports-data/main",
).rstrip("/")
TARGET_BUCKET = os.environ["TARGET_BUCKET"]
TARGET_PREFIX = os.environ.get("TARGET_PREFIX", "raw/ourairports").strip("/")
DEFAULT_DATASETS = [
    d.strip() for d in os.environ.get("DATASETS", "airports,countries").split(",") if d.strip()
]

EXPECTED_COLUMNS = {
    "airports": {"id", "ident", "type", "name", "latitude_deg", "longitude_deg", "iso_country"},
    "countries": {"id", "code", "name", "continent"},
}

s3 = boto3.client("s3")


def download(url: str, retries: int = 3, timeout: int = 60) -> bytes:
    """Laedt eine Datei per HTTPS mit einfachem Retry/Backoff."""
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "aws-lambda-ourairports-ingest"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status != 200:
                    raise urllib.error.HTTPError(url, resp.status, "Unexpected status", resp.headers, None)
                return resp.read()
        except (urllib.error.URLError, TimeoutError) as exc:
            last_error = exc
            logger.warning("Download fehlgeschlagen (%s/%s) fuer %s: %s", attempt, retries, url, exc)
            time.sleep(2 ** attempt)
    raise RuntimeError(f"Download nach {retries} Versuchen fehlgeschlagen: {url}") from last_error


def validate_csv(name: str, body: bytes) -> dict:
    """Prueft Header und zaehlt Datensaetze (CSV-korrekt, auch bei Zeilenumbruechen in Feldern)."""
    text = body.decode("utf-8-sig")
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header:
        raise ValueError(f"{name}.csv ist leer")

    missing = EXPECTED_COLUMNS.get(name, set()) - set(header)
    if missing:
        raise ValueError(f"{name}.csv: fehlende Spalten {sorted(missing)}")

    row_count = sum(1 for _ in reader)
    if row_count == 0:
        raise ValueError(f"{name}.csv enthaelt keine Datenzeilen")

    return {"columns": header, "row_count": row_count}


def ingest_dataset(name: str, ingest_date: str, run_id: str) -> dict:
    url = f"{SOURCE_BASE_URL}/{name}.csv"
    logger.info("Lade %s", url)

    body = download(url)
    info = validate_csv(name, body)
    sha256 = hashlib.sha256(body).hexdigest()

    # Hive-Style-Partition -> direkt nutzbar mit Glue Crawler / Athena.
    # Fester Dateiname pro Tag = idempotent (erneuter Lauf am selben Tag ueberschreibt).
    key = f"{TARGET_PREFIX}/{name}/ingest_date={ingest_date}/{name}.csv"

    s3.put_object(
        Bucket=TARGET_BUCKET,
        Key=key,
        Body=body,
        ContentType="text/csv; charset=utf-8",
        Metadata={
            "source-url": url,
            "sha256": sha256,
            "row-count": str(info["row_count"]),
            "run-id": run_id,
        },
    )
    logger.info("%s: %s Zeilen -> s3://%s/%s", name, info["row_count"], TARGET_BUCKET, key)

    return {
        "dataset": name,
        "source_url": url,
        "s3_uri": f"s3://{TARGET_BUCKET}/{key}",
        "bytes": len(body),
        "row_count": info["row_count"],
        "columns": info["columns"],
        "sha256": sha256,
    }


def lambda_handler(event, context):
    now = datetime.now(timezone.utc)
    ingest_date = now.strftime("%Y-%m-%d")
    run_id = now.strftime("%Y%m%dT%H%M%SZ")

    # Optional per Event ueberschreibbar, z.B. {"datasets": ["airports"]}
    datasets = (event or {}).get("datasets") or DEFAULT_DATASETS

    results, errors = [], []
    for name in datasets:
        try:
            results.append(ingest_dataset(name, ingest_date, run_id))
        except Exception as exc:  # ein fehlerhaftes Dataset blockiert die anderen nicht
            logger.exception("Fehler bei %s", name)
            errors.append({"dataset": name, "error": str(exc)})

    # Manifest fuer Nachvollziehbarkeit / Lineage (ausserhalb der Datenordner,
    # damit Glue/Athena es nicht als Tabellendaten liest)
    manifest = {
        "run_id": run_id,
        "ingest_date": ingest_date,
        "source": "OurAirports (https://github.com/davidmegginson/ourairports-data)",
        "results": results,
        "errors": errors,
    }
    s3.put_object(
        Bucket=TARGET_BUCKET,
        Key=f"{TARGET_PREFIX}/_manifests/ingest_date={ingest_date}/manifest_{run_id}.json",
        Body=json.dumps(manifest, indent=2).encode("utf-8"),
        ContentType="application/json",
    )

    if errors:
        # Exception -> Lambda-Lauf gilt als fehlgeschlagen (Retry / Alarm / DLQ greifen)
        raise RuntimeError(f"Ingest teilweise fehlgeschlagen: {errors}")

    return {"statusCode": 200, "body": json.dumps(manifest)}
