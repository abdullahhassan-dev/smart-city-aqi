"""
Smart City IoT Air Quality Sensor Simulator
Generates readings for 10 sensors across 5 Pakistani cities every 10 seconds.
Saves to CSV and inserts directly into Snowflake RAW.IOT_READINGS.
"""
import csv
import math
import os
import random
import time
from datetime import datetime, timezone

import snowflake.connector

from config import SENSORS, ZONE_BASE_RANGES, CSV_PATH, SNOWFLAKE_CONFIG

# ─── EPA AQI breakpoints ───────────────────────────────────────────────
AQI_BREAKPOINTS = [
    # (C_lo, C_hi, I_lo, I_hi, label)
    (0.0,    12.0,   0,   50,  "GOOD"),
    (12.1,   35.4,   51,  100, "MODERATE"),
    (35.5,   55.4,   101, 150, "UNHEALTHY FOR SENSITIVE"),
    (55.5,   150.4,  151, 200, "UNHEALTHY"),
    (150.5,  250.4,  201, 300, "VERY UNHEALTHY"),
    (250.5,  500.4,  301, 500, "HAZARDOUS"),
]

def calculate_aqi(pm25: float):
    """EPA piecewise-linear AQI from PM2.5. Returns (aqi_value, severity_label)."""
    for c_lo, c_hi, i_lo, i_hi, label in AQI_BREAKPOINTS:
        if c_lo <= pm25 <= c_hi:
            aqi = ((i_hi - i_lo) / (c_hi - c_lo)) * (pm25 - c_lo) + i_lo
            return round(aqi, 1), label
    # Above 500.4 → cap at HAZARDOUS
    if pm25 > 500.4:
        return 500.0, "HAZARDOUS"
    return 0.0, "GOOD"

def time_of_day_multiplier() -> float:
    """Peaks midday per spec formula."""
    hour = datetime.now(timezone.utc).hour
    return 1.0 + 0.3 * math.sin((hour - 8) * math.pi / 12)

def add_noise(value: float, pct: float = 0.15) -> float:
    return value * (1 + random.uniform(-pct, pct))

def generate_reading(sensor: dict) -> dict:
    zone = sensor["zone_type"]
    base = ZONE_BASE_RANGES[zone]
    tod_mult = time_of_day_multiplier()

    # Base PM2.5 with noise + time-of-day effect
    pm25 = random.uniform(*base["pm25"]) * tod_mult
    pm25 = add_noise(pm25)

    # 15% chance of anomaly spike (2.5–4.0×)
    if random.random() < 0.15:
        pm25 *= random.uniform(2.5, 4.0)

    pm25 = round(max(0.0, min(pm25, 500.0)), 2)

    # PM10 is always >= PM2.5
    pm10_base = pm25 * random.uniform(1.1, 1.8)
    pm10 = round(min(pm10_base, 600.0), 2)

    co2  = round(add_noise(random.uniform(*base["co2"])), 1)
    co2  = max(400.0, min(co2, 2000.0))

    temp = round(add_noise(random.uniform(*base["temp"])), 1)
    temp = max(15.0, min(temp, 45.0))

    humidity = round(random.uniform(10, 90), 1)
    wind     = round(random.uniform(0, 60), 1)

    aqi_value, severity = calculate_aqi(pm25)

    return {
        "sensor_id":     sensor["sensor_id"],
        "city":          sensor["city"],
        "zone_type":     zone,
        "pm25":          pm25,
        "pm10":          pm10,
        "co2_ppm":       co2,
        "temperature_c": temp,
        "humidity_pct":  humidity,
        "wind_speed_kmh":wind,
        "aqi_value":     aqi_value,
        "severity":      severity,
        "recorded_at":   datetime.now(timezone.utc).isoformat(),
    }

# ─── Snowflake helpers ─────────────────────────────────────────────────
def get_snowflake_connection():
    if not SNOWFLAKE_CONFIG.get("user"):
        print("⚠️ Snowflake credentials not configured; continuing in CSV-only mode.")
        print("   Create a .env file with SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, and SNOWFLAKE_PASSWORD.")
        return None
    try:
        return snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    except Exception as e:
        print(f"⚠️ Snowflake connection skipped: {e}")
        return None

INSERT_SQL = """
INSERT INTO RAW.IOT_READINGS
    (sensor_id, city, zone_type, pm25, pm10, co2_ppm,
     temperature_c, humidity_pct, wind_speed_kmh,
     aqi_value, severity, recorded_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

def insert_to_snowflake(conn, reading: dict):
    cur = conn.cursor()
    try:
        cur.execute(INSERT_SQL, (
            reading["sensor_id"], reading["city"], reading["zone_type"],
            reading["pm25"], reading["pm10"], reading["co2_ppm"],
            reading["temperature_c"], reading["humidity_pct"], reading["wind_speed_kmh"],
            reading["aqi_value"], reading["severity"], reading["recorded_at"],
        ))
    finally:
        cur.close()

# ─── CSV helper ────────────────────────────────────────────────────────
CSV_FIELDS = [
    "sensor_id","city","zone_type","pm25","pm10","co2_ppm",
    "temperature_c","humidity_pct","wind_speed_kmh",
    "aqi_value","severity","recorded_at",
]

def append_to_csv(reading: dict):
    os.makedirs(os.path.dirname(CSV_PATH), exist_ok=True)
    file_exists = os.path.isfile(CSV_PATH)
    with open(CSV_PATH, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        if not file_exists:
            writer.writeheader()
        writer.writerow(reading)

# ─── Main loop ─────────────────────────────────────────────────────────
def run_simulator():
    print("=" * 60)
    print("  Smart City IoT Air Quality Simulator — Batch 05")
    print("  10 sensors • 1 reading / 10 sec • 5 cities")
    print("=" * 60)

    conn = get_snowflake_connection()
    if conn is not None:
        print("✅ Connected to Snowflake\n")
    else:
        print("⚠️ Snowflake not configured; continuing with local CSV output only.\n")

    batch = 0
    try:
        while True:
            batch += 1
            print(f"\n--- Batch {batch} @ {datetime.now(timezone.utc).isoformat()} ---")
            for sensor in SENSORS:
                reading = generate_reading(sensor)
                append_to_csv(reading)
                if conn is not None:
                    insert_to_snowflake(conn, reading)

                sev = reading["severity"]
                if sev in ("UNHEALTHY", "VERY UNHEALTHY", "HAZARDOUS"):
                    print(f"  ⚠️  {reading['sensor_id']:20s} | "
                          f"PM2.5={reading['pm25']:6.1f}  AQI={reading['aqi_value']:6.1f}  "
                          f"[{sev}]")
            time.sleep(10)
    except KeyboardInterrupt:
        print("\n\n🛑 Simulator stopped by user.")
    finally:
        if conn is not None:
            conn.close()

if __name__ == "__main__":
    run_simulator()