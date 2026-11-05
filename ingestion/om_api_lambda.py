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
    """Return the list of active airports from airports.yaml."""
    with open(path, encoding="utf-8") as f:
        config = yaml.safe_load(f)
    radius = config["defaults"]["poll_radius_nm"]
    airports = []
    for airport in config["airports"]:
        if airport["active"]:
            airport.setdefault("poll_radius_nm", radius)
            airports.append(airport)
    print(airports)
    return airports


def assemble_url(lat, long, url):
    """Assemble the API URL with the given latitude and longitude and a list of wanted parameters."""

    params = {
    "latitude": lat,
    "longitude": long,
    "hourly": ["rain", "showers", "snowfall", "precipitation", "visibility", "wind_speed_10m", "wind_speed_80m", "wind_speed_120m", "wind_speed_180m", "wind_direction_10m", "wind_direction_80m", "wind_direction_180m", "wind_direction_120m", "wind_gusts_10m"],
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




def fetch():
    for airport in load_airports(CONFIG_PATH):
        lat = airport["latitude"]
        long = airport["longitude"]
        assemble_url(lat, long, API_BASE_URL)
    
        #API-call mit URL
        api_file = urllib.request.urlopen(url, timeout= 10)


        #umwandeln des api-files in ein JSON
        api_file = json.loads(api_file.read())
        print(api_file)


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






if __name__ == "__main__":
    lambda_handler()
    load_airports(CONFIG_PATH)






