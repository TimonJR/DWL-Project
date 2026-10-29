"""
Lambda: Live-ADS-B-Snapshot around airport and save raw as JSON to S3.


Configuration -> Environment:
    BUCKET   Name  S3-Buckets (Pflicht)
    PREFIX   optional, Standard "raw"

Test-Event (all optional):
    {"airport": "LSZH", "radius_nm": 25, "sources": ["adsb.lol", "airplanes.live", "adsb.fi"]}
"""
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone

import boto3

AIRPORTS = {"LSZH": (47.458056, 8.548056)}

SOURCES = {
    "adsb.lol": "https://api.adsb.lol/v2/point/{lat}/{lon}/{radius}",
    "airplanes.live": "https://api.airplanes.live/v2/point/{lat}/{lon}/{radius}",
    "adsb.fi": "https://opendata.adsb.fi/api/v3/lat/{lat}/lon/{lon}/dist/{radius}",
}
HEADERS = {"User-Agent": "HSLU-DWDL-student-project (pascal.ingold@stud.hslu.ch)",
           "Accept": "application/json"}
LOW_ALT_FT = 10_000

s3 = boto3.client("s3")


def fetch(url: str) -> bytes:
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=15) as r:
        return r.read()


def summarize(payload: dict) -> dict:
    aircraft = payload.get("ac") or payload.get("aircraft") or []
    on_ground = low = high = 0
    for a in aircraft:
        alt = a.get("alt_baro")
        if alt == "ground":
            on_ground += 1
        elif isinstance(alt, (int, float)) and alt < LOW_ALT_FT:
            low += 1
        else:
            high += 1
    return {
        "aircraft_total": len(aircraft),
        "unique_icao24": len({a.get("hex") for a in aircraft if a.get("hex")}),
        "on_ground": on_ground,
        "below_10000ft": low,
        "overflights_or_unknown_alt": high,
    }


def lambda_handler(event, context):
    event = event or {}
    airport = event.get("airport", "LSZH")
    radius = int(event.get("radius_nm", 25))
    sources = event.get("sources", list(SOURCES))
    bucket = os.environ["BUCKET"]
    prefix = os.environ.get("PREFIX", "raw")
    lat, lon = AIRPORTS[airport]

    errors = {}
    for source in sources:
        url = SOURCES[source].format(lat=lat, lon=lon, radius=radius)
        try:
            body = fetch(url)
            payload = json.loads(body)
        except urllib.error.HTTPError as e:
            errors[source] = f"HTTP {e.code} {e.reason}"
            continue
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
            errors[source] = f"{type(e).__name__}: {e}"
            continue

        ts = datetime.now(timezone.utc)
        key = (f"{prefix}/source={source}/airport={airport}/"
               f"date={ts:%Y-%m-%d}/{ts:%Y%m%dT%H%M%SZ}.json")
        s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")

        result = {"source": source, "s3_key": key, "bytes": len(body),
                  **summarize(payload), "failed_sources": errors}
        print(json.dumps(result))
        return result

    # keine Quelle erreichbar -> als Fehler melden, damit es in CloudWatch auffällt
    raise RuntimeError(f"Alle Quellen fehlgeschlagen: {json.dumps(errors)}")
