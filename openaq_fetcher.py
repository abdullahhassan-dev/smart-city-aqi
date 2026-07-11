"""
OpenAQ V3 API Fetcher — pulls real reference AQI data for Pakistan.
Fetches locations → sensors → latest measurements, then loads to Snowflake RAW.OPENAQ_RAW.
"""
import json
import time
from datetime import datetime, timezone

import requests
import snowflake.connector

from config import OPENAQ_API_KEY, OPENAQ_BASE_URL, SNOWFLAKE_CONFIG

HEADERS = {"X-API-Key": OPENAQ_API_KEY}

def fetch_json(endpoint: str, params: dict = None) -> dict:
    url = f"{OPENAQ_BASE_URL}{endpoint}"
    for attempt in range(3):
        try:
            resp = requests.get(url, headers=HEADERS, params=params, timeout=30)
            resp.raise_for_status()
            time.sleep(1)  # stay within rate limit
            return resp.json()
        except requests.RequestException as e:
            print(f"  Retry {attempt+1}/3 — {e}")
            time.sleep(3)
    raise RuntimeError(f"Failed after 3 retries: {endpoint}")

def get_pakistan_locations() -> list:
    print("Step 1 — Fetching Pakistan locations ...")
    data = fetch_json("locations", params={"countries_id": 60, "limit": 200})
    # country_id=60 is Pakistan in OpenAQ; alternatively use "country_id=PK"
    locations = []
    for loc in data.get("results", []):
        locations.append({
            "location_id":   loc.get("id"),
            "station_name":  loc.get("name", ""),
            "city":          loc.get("locality") or loc.get("name", "Unknown"),
            "country_code":  loc.get("country", {}).get("code", "PK"),
            "latitude":      loc.get("coordinates", {}).get("latitude"),
            "longitude":     loc.get("coordinates", {}).get("longitude"),
        })
    print(f"  Found {len(locations)} locations in Pakistan")
    return locations

def get_latest_measurements(location_id: int) -> list:
    data = fetch_json(f"locations/{location_id}/latest")
    measurements = []
    for sensor in data.get("results", []):
        latest = sensor.get("latest", {})
        param = sensor.get("parameter", {})
        measurements.append({
            "location_id":     location_id,
            "pollutant_type":  param.get("name", ""),
            "unit":            param.get("units", ""),
            "pollutant_value": latest.get("value"),
            "recorded_at":     latest.get("datetime", {}).get("utc"),
        })
    return measurements

INSERT_SQL = """
INSERT INTO RAW.OPENAQ_RAW
    (location_id, station_name, city, country_code,
     latitude, longitude, pollutant_type, pollutant_value,
     unit, recorded_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

def load_to_snowflake(rows: list):
    if not SNOWFLAKE_CONFIG.get("user"):
        print("⚠️ Snowflake credentials not configured; skipping Snowflake load.")
        print("   Create a .env file with SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, and SNOWFLAKE_PASSWORD.")
        return

    try:
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    except Exception as e:
        print(f"⚠️ Snowflake connection skipped: {e}")
        return

    cur = conn.cursor()
    try:
        for r in rows:
            cur.execute(INSERT_SQL, (
                r["location_id"], r["station_name"], r["city"], r["country_code"],
                r["latitude"], r["longitude"], r["pollutant_type"], r["pollutant_value"],
                r["unit"], r["recorded_at"],
            ))
        print(f"  ✅ Inserted {len(rows)} rows into RAW.OPENAQ_RAW")
    finally:
        cur.close()
        conn.close()

def run():
    if not OPENAQ_API_KEY:
        print("⚠️ OPENAQ_API_KEY not set; skipping external fetch and writing an empty backup file.")
        with open("data/openaq_raw.json", "w") as f:
            json.dump([], f, indent=2, default=str)
        return

    locations = get_pakistan_locations()
    all_rows = []

    print("\nStep 2 & 3 — Fetching latest measurements per location ...")
    for loc in locations:
        print(f"  → {loc['station_name']} ({loc['city']})")
        try:
            measurements = get_latest_measurements(loc["location_id"])
            for m in measurements:
                row = {**loc, **m}
                all_rows.append(row)
        except Exception as e:
            print(f"    ⚠️  Skipped: {e}")

    print(f"\nTotal measurements collected: {len(all_rows)}")
    if all_rows:
        load_to_snowflake(all_rows)

    # Save to JSON for ETL fallback
    with open("data/openaq_raw.json", "w") as f:
        json.dump(all_rows, f, indent=2, default=str)
    print("✅ Saved backup to data/openaq_raw.json")

if __name__ == "__main__":
    run()