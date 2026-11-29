import json
import urllib.request
from datetime import datetime, timezone
import boto3

s3 = boto3.client("s3")
BUCKET = "budapest-bike-pipeline-david-2026"

def fetch_json(url):
    req = urllib.request.Request(url, headers={"User-Agent": "BudapestBikePipeline/1.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode("utf-8"))

def lambda_handler(event, context):
    now = datetime.now(timezone.utc)
    prefix = f"year={now.year}/month={now.month:02d}/day={now.day:02d}/hour={now.hour:02d}"
    ts_str = now.strftime("%Y%m%d_%H%M%S")
    ingested_iso = now.isoformat()

    # 1. MOL Bubi GBFS (auto-discover station_information & station_status)
    gbfs_root = fetch_json("https://gbfs.urbansharing.com/molbubi.hu/gbfs.json")
    feeds = {f["name"]: f["url"] for f in gbfs_root["data"]["en"]["feeds"]}
    station_info = fetch_json(feeds["station_information"])
    station_status = fetch_json(feeds["station_status"])

    bubi_payload = {
        "ingested_at_utc": ingested_iso,
        "station_information": station_info,
        "station_status": station_status
    }
    bubi_key = f"raw/mol_bubi/{prefix}/bubi_{ts_str}.json"
    s3.put_object(Bucket=BUCKET, Key=bubi_key, Body=json.dumps(bubi_payload), ContentType="application/json")

    # 2. Open-Meteo Weather (Budapest: 47.4979 N, 19.0402 E)
    weather_url = (
        "https://api.open-meteo.com/v1/forecast?latitude=47.4979&longitude=19.0402"
        "&current=temperature_2m,apparent_temperature,relative_humidity_2m,precipitation,rain,wind_speed_10m,weather_code"
    )
    weather_data = fetch_json(weather_url)
    weather_data["ingested_at_utc"] = ingested_iso
    weather_key = f"raw/weather/{prefix}/weather_{ts_str}.json"
    s3.put_object(Bucket=BUCKET, Key=weather_key, Body=json.dumps(weather_data), ContentType="application/json")

    # 3. Nager.Date Hungarian Public Holidays (dynamic current UTC year)
    holidays_url = f"https://date.nager.at/api/v3/PublicHolidays/{now.year}/HU"
    holidays_data = fetch_json(holidays_url)
    holidays_key = f"raw/holidays/{prefix}/holidays_HU_{ts_str}.json"
    s3.put_object(Bucket=BUCKET, Key=holidays_key, Body=json.dumps(holidays_data), ContentType="application/json")

    return {
        "statusCode": 200,
        "body": json.dumps({
            "message": "Successfully ingested all 3 data sources",
            "stations_count": len(station_status["data"]["stations"]),
            "weather_temp_c": weather_data["current"]["temperature_2m"],
            "hu_holidays_count": len(holidays_data),
            "files": [bubi_key, weather_key, holidays_key]
        })
    }
