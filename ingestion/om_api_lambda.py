import gzip
import json
import logging
import os
import time
import urllib.request
from datetime import datetime, timezone

import boto3
import yaml



API_BASE_URL = "https://api.open-meteo.com/v1/forecast?"
BRONZE_BUCKET = os.environ["BRONZE_BUCKET"]
BRONZE_PREFIX = "bronze/open-meteo"
CONFIG_PATH = os.environ.get("AIRPORTS_CONFIG", "config/airports.yaml")
MAX_RETRIES = 3

logger = logging.getLogger()
logger.setLevel(logging.INFO)
s3 = boto3.client("s3")

def load_airports(path):
    """Return the list of active airports from airports.yaml in form of a dictionary with the airport ICAO code as key and the airport information as value."""
    with open(path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    radius = config["defaults"]["poll_radius_nm"]
    airports = []
    for airport in config["airports"]:
        if airport["active"]:
            airports.append(airport)
    return airports


def assemble_url(lat, long, url):
    """Assemble the API URL with the given latitude and longitude and a list of wanted parameters."""

    params = {
    "latitude": lat,
    "longitude": long,
    # weather_code, temperature_2m, cloud_cover added for dim_weather / fact tables
    "current": ["weather_code", "temperature_2m", "cloud_cover",
               "rain", "showers", "snowfall", "precipitation", "visibility", 
               "wind_speed_10m", "wind_speed_80m", "wind_speed_120m", "wind_speed_180m", 
               "wind_direction_10m", "wind_direction_80m", "wind_direction_180m", "wind_direction_120m", 
               "wind_gusts_10m"],
    }
    
    count = 0

    for key,value in params.items():
        count += 1
        url = url + str(key) + "=" 

        innercount = 0

        if isinstance(value, list):
            for element in value:
                innercount += 1
                url += element
                if innercount != len(value):
                    url += ","
        else:
            url += str(value) 
        if count != len(params):
            url += "&"
    return url




def fetch(lat, long):

    url = assemble_url(lat, long, API_BASE_URL)
    for attempt in range(1, MAX_RETRIES + 1):
        #API-call mit URL
        try:
            api_file = urllib.request.urlopen(url=url, timeout=10)
            return api_file.read()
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
        f"/open-meteo_{airport_icao}_{ingestion_time:%Y%m%dT%H%M%SZ}.json.gz"
    )
    s3.put_object(
        Bucket=BRONZE_BUCKET,
        Key=key,
        Body=gzip.compress(body),
        Metadata={
            "source": "open-meteo",
            "airport_icao": airport_icao,
            "ingestion_ts": ingestion_time.isoformat(),
        },
    )
    return key




def lambda_handler(event, context):
    stored, failed = [], []
    airports = load_airports(CONFIG_PATH)

    for airport in airports:
        icao = airport["icao"]

        try:
            body = fetch(airport["lat"], airport["lon"])
            ingestion_time = datetime.now(timezone.utc)
            key = save_to_bronze(icao, body, ingestion_time)
            stored.append(icao)
        except Exception as e:
            # If one airport fails, continue with the others
            logger.error(f"{icao}: ingestion failed: {e}")
            failed.append(icao)
        time.sleep(1)  # small pause between requests

    if not stored:
        raise RuntimeError(f"Ingestion failed for all airports: {failed}")
    
    logger.info(f"Ingestion completed. Stored: {stored}, Failed: {failed}")
    return {"stored": stored, "failed": failed}