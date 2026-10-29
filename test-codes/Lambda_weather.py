"""
Lambda: hourly weather from Open-Meteo and save raw to S3.

Configuration -> Environment Variables:
    BUCKET   Name of S3-Buckets (MUST)
    PREFIX   optional, Standard "raw"

"""
import json
import os
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import boto3

AIRPORTS = {"LSZH": (47.458056, 8.548056)}

HOURLY = [
    "weather_code", "temperature_2m", "precipitation", "rain", "snowfall",
    "wind_speed_10m", "wind_gusts_10m", "wind_direction_10m",
    "visibility", "cloud_cover_low",
]
SEVERE = set(range(61, 66)) | set(range(71, 78)) | set(range(95, 100))

s3 = boto3.client("s3")


def lambda_handler(event, context):
    event = event or {}
    airport = event.get("airport", "LSZH")
    past_days = int(event.get("past_days", 2))
    bucket = os.environ["BUCKET"]
    prefix = os.environ.get("PREFIX", "raw")

    lat, lon = AIRPORTS[airport]
    params = {
        "latitude": lat, "longitude": lon, "timezone": "UTC", "wind_speed_unit": "kn",
        "past_days": past_days, "forecast_days": 1, "hourly": ",".join(HOURLY),
    }
    url = "https://api.open-meteo.com/v1/forecast?" + urllib.parse.urlencode(params)

    with urllib.request.urlopen(url, timeout=20) as r:
        body = r.read()
    data = json.loads(body)

    ts = datetime.now(timezone.utc)
    key = (f"{prefix}/source=open-meteo/airport={airport}/"
           f"date={ts:%Y-%m-%d}/{ts:%Y%m%dT%H%M%SZ}.json")
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")

    codes = data["hourly"]["weather_code"]
    result = {
        "s3_key": key,
        "bytes": len(body),
        "hours": len(codes),
        "severe_hours": sum(1 for c in codes if c in SEVERE),
    }
    print(json.dumps(result))
    return result