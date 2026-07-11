"""
ETL Pipeline — Extracts from Bronze (Snowflake RAW tables),
transforms with Pandas, loads into Silver (CLEAN.AQI_CLEAN).
Then triggers Gold aggregation via SQL.
"""
import os

import pandas as pd
import snowflake.connector

from config import SNOWFLAKE_CONFIG

# ─── EPA AQI breakpoints for categorization ───────────────────────────
AQI_BREAKPOINTS = [
    (0,    50,  "Good",                       "LOW"),
    (51,   100, "Moderate",                   "LOW"),
    (101,  150, "Unhealthy for Sensitive",    "MEDIUM"),
    (151,  200, "Unhealthy",                  "HIGH"),
    (201,  300, "Very Unhealthy",             "HIGH"),
    (301,  500, "Hazardous",                  "CRITICAL"),
]

def categorize_aqi(aqi: float):
    for lo, hi, cat, risk in AQI_BREAKPOINTS:
        if lo <= aqi <= hi:
            return cat, risk
    return "Hazardous", "CRITICAL"

def get_connection():
    if not SNOWFLAKE_CONFIG.get("user"):
        print("⚠️ Snowflake credentials not configured; using local files as fallback.")
        print("   Create a .env file with SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, and SNOWFLAKE_PASSWORD.")
        return None
    try:
        return snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    except Exception as e:
        print(f"⚠️ Snowflake connection skipped: {e}")
        return None

def fetch_bronze_iot(conn) -> pd.DataFrame:
    if conn is None:
        path = "data/iot_readings.csv"
        if os.path.exists(path):
            df = pd.read_csv(path)
            if "recorded_at" in df.columns:
                df["recorded_at"] = pd.to_datetime(df["recorded_at"], errors="coerce")
            return df
        return pd.DataFrame()

    sql = """
        SELECT sensor_id, city, zone_type, pm25, pm10, co2_ppm,
               temperature_c, humidity_pct, wind_speed_kmh,
               aqi_value, severity, recorded_at
        FROM RAW.IOT_READINGS
    """
    return pd.read_sql(sql, conn)

def fetch_bronze_openaq(conn) -> pd.DataFrame:
    if conn is None:
        path = "data/openaq_raw.json"
        if os.path.exists(path):
            try:
                return pd.read_json(path)
            except Exception:
                return pd.DataFrame()
        return pd.DataFrame()

    sql = """
        SELECT location_id, station_name, city, country_code,
               latitude, longitude, pollutant_type, pollutant_value,
               unit, recorded_at
        FROM RAW.OPENAQ_RAW
    """
    return pd.read_sql(sql, conn)

# ─── IoT Transform ────────────────────────────────────────────────────
def transform_iot(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df

    # Drop nulls
    df = df.dropna(subset=["pm25", "aqi_value"])

    # Validate ranges
    df = df[(df["pm25"] >= 0) & (df["pm25"] <= 500)]
    df = df[(df["co2_ppm"] >= 400) & (df["co2_ppm"] <= 2000)]
    df = df[(df["humidity_pct"] >= 0) & (df["humidity_pct"] <= 100)]

    # Deduplicate
    df = df.drop_duplicates(subset=["sensor_id", "recorded_at"])

    # Enrich
    cats = df["aqi_value"].apply(categorize_aqi)
    df["aqi_category"] = cats.apply(lambda x: x[0])
    df["health_risk"]  = cats.apply(lambda x: x[1])
    df["source"]       = "iot_simulator"
    df["latitude"]     = None
    df["longitude"]    = None

    # Ensure recorded_at is proper datetime
    df["recorded_at"] = pd.to_datetime(df["recorded_at"]).dt.tz_localize(None)

    # Select Silver columns
    silver_cols = ["source","city","sensor_id","pm25","pm10","co2_ppm",
                   "aqi_value","aqi_category","health_risk",
                   "latitude","longitude","recorded_at"]
    return df[silver_cols]

# ─── OpenAQ Transform ─────────────────────────────────────────────────
def transform_openaq(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df

    # Filter to pm25 and pm10 only
    df = df[df["pollutant_type"].isin(["pm25", "pm10"])]

    # Drop non-positive values
    df = df[df["pollutant_value"] > 0]

    # Convert to UTC
    df["recorded_at"] = pd.to_datetime(df["recorded_at"], utc=True).dt.tz_localize(None)

    # Pivot: separate pm25 and pm10 into columns
    pivoted = df.pivot_table(
        index=["city", "location_id", "latitude", "longitude", "recorded_at"],
        columns="pollutant_type",
        values="pollutant_value",
        aggfunc="first"
    ).reset_index()

    # Rename
    if "pm25" in pivoted.columns:
        pivoted["pm25"] = pivoted["pm25"].astype(float)
    else:
        pivoted["pm25"] = None
    if "pm10" in pivoted.columns:
        pivoted["pm10"] = pivoted["pm10"].astype(float)
    else:
        pivoted["pm10"] = None

    # Compute AQI from pm25
    def calc_aqi(pm25):
        if pd.isna(pm25):
            return None, None, None
        breakpoints = [
            (0,12,0,50),(12.1,35.4,51,100),(35.5,55.4,101,150),
            (55.5,150.4,151,200),(150.5,250.4,201,300),(250.5,500.4,301,500),
        ]
        for c_lo,c_hi,i_lo,i_hi in breakpoints:
            if c_lo <= pm25 <= c_hi:
                aqi = ((i_hi-i_lo)/(c_hi-c_lo))*(pm25-c_lo)+i_lo
                return round(aqi,1), None, None  # category set below
        return 500.0, None, None

    aqi_results = pivoted["pm25"].apply(lambda v: calc_aqi(v)[0] if pd.notna(v) else None)
    pivoted["aqi_value"] = aqi_results

    cats = pivoted["aqi_value"].apply(lambda v: categorize_aqi(v) if pd.notna(v) else ("Unknown","LOW"))
    pivoted["aqi_category"] = cats.apply(lambda x: x[0])
    pivoted["health_risk"]  = cats.apply(lambda x: x[1])

    pivoted["source"]    = "openaq_v3"
    pivoted["sensor_id"] = None
    pivoted["co2_ppm"]   = None

    silver_cols = ["source","city","sensor_id","pm25","pm10","co2_ppm",
                   "aqi_value","aqi_category","health_risk",
                   "latitude","longitude","recorded_at"]
    return pivoted[silver_cols]

# ─── Load to Silver ───────────────────────────────────────────────────
def load_to_silver(conn, df: pd.DataFrame):
    if df.empty:
        print("  ⚠️  No rows to load")
        return

    if conn is None:
        df.to_csv("data/aqi_clean.csv", index=False)
        print("  ✅ Wrote local silver data to data/aqi_clean.csv")
        return

    cur = conn.cursor()
    insert_sql = """
        INSERT INTO CLEAN.AQI_CLEAN
            (source, city, sensor_id, pm25, pm10, co2_ppm,
             aqi_value, aqi_category, health_risk,
             latitude, longitude, recorded_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    rows = [tuple(x) for x in df[[
        "source","city","sensor_id","pm25","pm10","co2_ppm",
        "aqi_value","aqi_category","health_risk",
        "latitude","longitude","recorded_at"
    ]].values]
    cur.executemany(insert_sql, rows)
    print(f"  ✅ Inserted {len(rows)} rows into CLEAN.AQI_CLEAN")
    cur.close()

def refresh_gold(conn):
    """Run the MERGE SQL to populate ANALYTICS.CITY_DAILY."""
    cur = conn.cursor()
    merge_sql = """
    MERGE INTO ANALYTICS.CITY_DAILY AS target
    USING (
        SELECT
            city,
            DATE(recorded_at) AS report_date,
            ROUND(AVG(aqi_value),1) AS avg_aqi,
            ROUND(MAX(aqi_value),1) AS max_aqi,
            ROUND(MIN(aqi_value),1) AS min_aqi,
            ROUND(AVG(pm25),1)      AS avg_pm25,
            ROUND(AVG(co2_ppm),1)   AS avg_co2,
            (SELECT c2.health_risk FROM CLEAN.AQI_CLEAN c2
             WHERE c2.city = CLEAN.AQI_CLEAN.city
               AND DATE(c2.recorded_at) = DATE(CLEAN.AQI_CLEAN.recorded_at)
             GROUP BY c2.health_risk ORDER BY COUNT(*) DESC LIMIT 1) AS dominant_risk,
            COUNT(*) AS reading_count
        FROM CLEAN.AQI_CLEAN
        GROUP BY city, DATE(recorded_at)
    ) AS source
    ON target.city = source.city AND target.report_date = source.report_date
    WHEN MATCHED THEN UPDATE SET
        avg_aqi=source.avg_aqi, max_aqi=source.max_aqi, min_aqi=source.min_aqi,
        avg_pm25=source.avg_pm25, avg_co2=source.avg_co2,
        dominant_risk=source.dominant_risk, reading_count=source.reading_count,
        created_at=CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (city, report_date, avg_aqi, max_aqi, min_aqi, avg_pm25, avg_co2,
         dominant_risk, reading_count)
    VALUES
        (source.city, source.report_date, source.avg_aqi, source.max_aqi,
         source.min_aqi, source.avg_pm25, source.avg_co2,
         source.dominant_risk, source.reading_count)
    """
    cur.execute(merge_sql)
    print("  ✅ Gold layer (ANALYTICS.CITY_DAILY) refreshed")
    cur.close()

# ─── Main ─────────────────────────────────────────────────────────────
def run():
    print("=" * 60)
    print("  ETL PIPELINE — Bronze → Silver → Gold")
    print("=" * 60)

    conn = get_connection()

    # ─── Extract ───
    print("\n📦 Extracting from Bronze ...")
    iot_df = fetch_bronze_iot(conn)
    openaq_df = fetch_bronze_openaq(conn)
    print(f"  IoT rows:    {len(iot_df)}")
    print(f"  OpenAQ rows: {len(openaq_df)}")

    # ─── Transform ───
    print("\n🔧 Transforming ...")
    iot_clean = transform_iot(iot_df)
    openaq_clean = transform_openaq(openaq_df)
    combined = pd.concat([iot_clean, openaq_clean], ignore_index=True)
    print(f"  Combined clean rows: {len(combined)}")

    # ─── Load ───
    print("\n💾 Loading to Silver ...")
    if conn is not None:
        # Clear silver for idempotent reload (optional — comment out for incremental)
        cur = conn.cursor()
        cur.execute("TRUNCATE TABLE CLEAN.AQI_CLEAN")
        cur.close()
    load_to_silver(conn, combined)

    # ─── Gold ───
    if conn is not None:
        print("\n🏆 Refreshing Gold layer ...")
        refresh_gold(conn)
        conn.close()

    print("\n✅ ETL Pipeline complete!")

if __name__ == "__main__":
    run()