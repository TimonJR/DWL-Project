import json 
import urllib.request
import time
import os
import json
import boto3
import yaml

CONFIG_PATH = os.environ.get("AIRPORTS_CONFIG", "config/airports.yaml")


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
    json.loads(airports)
    return airports


#setting up the URL. with the params we can adjust where and what we want to call. 
def fetch():

    url = "https://api.open-meteo.com/v1/forecast?"
    params = {
    "latitude": 52.52,
    "longitude": 13.41,
    "hourly": ["rain", "showers", "snowfall", "precipitation", "visibility", "wind_speed_10m", "wind_speed_80m", "wind_speed_120m", "wind_speed_180m", "wind_direction_10m", "wind_direction_80m", "wind_direction_180m", "wind_direction_120m", "wind_gusts_10m"],
    }

    count = 0

    for key,value in params.items():
        count += 1
        url += str(key) + "=" 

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


    #API-call mit URL
    api_file = urllib.request.urlopen(url, timeout= 10)


    #umwandeln des api-files in ein JSON
    api_file = json.loads(api_file.read())
    print(api_file)



if __name__ == "__main__":
    lambda_handler()
    load_airports(CONFIG_PATH)






