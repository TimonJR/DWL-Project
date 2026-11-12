"""
adsb.lol ingestion (API -> S3 bronze layer)

Runs every 2 minutes (EventBridge Scheduler). For each active airport in
config/airports.yaml, it requests all aircraft within a radius around the
airport and stores the raw API response in S3:

s3://<BRONZE_BUCKET>/bronze/adsb_lol/airport=<ICAO>/date=YYYY-MM-DD/hour=HH/<file>.json.gz
"""

import gzip
import json
import logging
import os
import time
import urllib.request
from datetime import datetime, timezone

import boto3
import yaml

API_BASE_URL = "https://api.adsb.lol/v2"
BRONZE_BUCKET = os.environ["BRONZE_BUCKET"]
BRONZE_PREFIX = "bronze/adsb_lol"
CONFIG_PATH = os.environ.get("AIRPORTS_CONFIG", "config/airports.yaml")
MAX_RETRIES = 3

logger = logging.getLogger()
logger.setLevel(logging.INFO)
s3 = boto3.client("s3")


def load_airports(path):
    """Return the list of active airports from airports.yaml."""
    with open(path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    radius = config["defaults"]["poll_radius_nm"]
    airports = []
    for airport in config["airports"]:
        if airport["active"]:
            airport.setdefault("poll_radius_nm", radius)
            airports.append(airport)
    return airports


def fetch(url):
    """Call the API and return the raw response. Retries up to MAX_RETRIES times."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            with urllib.request.urlopen(url, timeout=10) as response:
                return response.read()
        except Exception as e:
            logger.warning(f"Attempt {attempt} failed for {url}: {e}")
            if attempt == MAX_RETRIES:
                raise
            time.sleep(2 ** attempt)  # wait 2 s, then 4 s


def save_to_bronze(airport_icao, body, ingestion_time):
    """Store the raw response gzip-compressed in the bronze layer."""
    key = (
        f"{BRONZE_PREFIX}/airport={airport_icao}"
        f"/date={ingestion_time:%Y-%m-%d}/hour={ingestion_time:%H}"
        f"/adsb_lol_{airport_icao}_{ingestion_time:%Y%m%dT%H%M%SZ}.json.gz"
    )
    s3.put_object(
        Bucket=BRONZE_BUCKET,
        Key=key,
        Body=gzip.compress(body),
        Metadata={
            "source": "adsb_lol",
            "airport_icao": airport_icao,
            "ingestion_ts": ingestion_time.isoformat(),
        },
    )
    return key


def lambda_handler(event, context):
    airports = load_airports(CONFIG_PATH)
    stored, failed = [], []

    for airport in airports:
        icao = airport["icao"]
        url = (f"{API_BASE_URL}/lat/{airport['lat']}/lon/{airport['lon']}"
               f"/dist/{airport['poll_radius_nm']}")
        try:
            body = fetch(url)
            ingestion_time = datetime.now(timezone.utc)
            key = save_to_bronze(icao, body, ingestion_time)
            n_aircraft = len(json.loads(body).get("ac") or [])
            logger.info(f"{icao}: {n_aircraft} aircraft stored in {key}")
            stored.append(icao)
        except Exception as e:
            # If one airport fails, continue with the others
            logger.error(f"{icao}: ingestion failed: {e}")
            failed.append(icao)
        time.sleep(1)  # small pause between requests (community API)

    if not stored:
        raise RuntimeError(f"Ingestion failed for all airports: {failed}")

    return {"stored": stored, "failed": failed}
