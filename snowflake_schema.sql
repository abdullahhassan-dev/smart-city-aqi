-- ════════════════════════════════════════════════════════════════════
--  SMART CITY AQI — Medallion Architecture Schema
-- ════════════════════════════════════════════════════════════════════

CREATE DATABASE IF NOT EXISTS SMART_CITY_AQI;
USE DATABASE SMART_CITY_AQI;

CREATE SCHEMA IF NOT EXISTS RAW;        -- Bronze
CREATE SCHEMA IF NOT EXISTS CLEAN;      -- Silver
CREATE SCHEMA IF NOT EXISTS ANALYTICS;  -- Gold

-- ─── BRONZE: RAW.IOT_READINGS ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS RAW.IOT_READINGS (
    reading_id     NUMBER AUTOINCREMENT PRIMARY KEY,
    sensor_id      VARCHAR(30),
    city           VARCHAR(100),
    zone_type      VARCHAR(30),
    pm25           FLOAT,
    pm10           FLOAT,
    co2_ppm        FLOAT,
    temperature_c  FLOAT,
    humidity_pct   FLOAT,
    wind_speed_kmh FLOAT,
    aqi_value      FLOAT,
    severity       VARCHAR(30),
    recorded_at    TIMESTAMP_NTZ,
    ingested_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ─── BRONZE: RAW.OPENAQ_RAW ──────────────────────────────────────────
CREATE TABLE IF NOT EXISTS RAW.OPENAQ_RAW (
    raw_id          NUMBER AUTOINCREMENT PRIMARY KEY,
    location_id     INTEGER,
    station_name    VARCHAR(200),
    city            VARCHAR(100),
    country_code    VARCHAR(5),
    latitude        FLOAT,
    longitude       FLOAT,
    pollutant_type  VARCHAR(20),
    pollutant_value FLOAT,
    unit            VARCHAR(20),
    recorded_at     TIMESTAMP_NTZ,
    ingested_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ─── SILVER: CLEAN.AQI_CLEAN ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS CLEAN.AQI_CLEAN (
    clean_id      NUMBER AUTOINCREMENT PRIMARY KEY,
    source        VARCHAR(20),       -- iot_simulator | openaq_v3
    city          VARCHAR(100),
    sensor_id     VARCHAR(30),       -- NULL for OpenAQ
    pm25          FLOAT,
    pm10          FLOAT,
    co2_ppm       FLOAT,
    aqi_value     FLOAT,
    aqi_category  VARCHAR(40),
    health_risk   VARCHAR(10),       -- LOW | MEDIUM | HIGH | CRITICAL
    latitude      FLOAT,
    longitude     FLOAT,
    recorded_at   TIMESTAMP_NTZ,
    processed_at  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ─── GOLD: ANALYTICS.CITY_DAILY ──────────────────────────────────────
CREATE TABLE IF NOT EXISTS ANALYTICS.CITY_DAILY (
    daily_id       NUMBER AUTOINCREMENT PRIMARY KEY,
    city           VARCHAR(100),
    report_date    DATE,
    avg_aqi        FLOAT,
    max_aqi        FLOAT,
    min_aqi        FLOAT,
    avg_pm25       FLOAT,
    avg_co2        FLOAT,
    dominant_risk  VARCHAR(10),
    reading_count  NUMBER,
    created_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ════════════════════════════════════════════════════════════════════
--  GOLD LAYER — Daily Aggregation (INSERT ... SELECT from Silver)
-- ════════════════════════════════════════════════════════════════════
-- Run this AFTER the ETL pipeline has populated CLEAN.AQI_CLEAN.
-- Use MERGE to make it idempotent (re-runnable without duplicates).

MERGE INTO ANALYTICS.CITY_DAILY AS target
USING (
    SELECT
        city,
        DATE(recorded_at)                          AS report_date,
        ROUND(AVG(aqi_value), 1)                    AS avg_aqi,
        ROUND(MAX(aqi_value), 1)                    AS max_aqi,
        ROUND(MIN(aqi_value), 1)                    AS min_aqi,
        ROUND(AVG(pm25), 1)                         AS avg_pm25,
        ROUND(AVG(co2_ppm), 1)                      AS avg_co2,
        MODE_WITHIN_GROUP(health_risk
            ORDER BY CASE health_risk
                WHEN 'CRITICAL' THEN 1
                WHEN 'HIGH'     THEN 2
                WHEN 'MEDIUM'   THEN 3
                WHEN 'LOW'      THEN 4
            END)                                    AS dominant_risk,
        COUNT(*)                                    AS reading_count
    FROM CLEAN.AQI_CLEAN
    GROUP BY city, DATE(recorded_at)
) AS source
ON target.city = source.city AND target.report_date = source.report_date
WHEN MATCHED THEN UPDATE SET
    avg_aqi       = source.avg_aqi,
    max_aqi       = source.max_aqi,
    min_aqi       = source.min_aqi,
    avg_pm25      = source.avg_pm25,
    avg_co2       = source.avg_co2,
    dominant_risk = source.dominant_risk,
    reading_count = source.reading_count,
    created_at    = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT
    (city, report_date, avg_aqi, max_aqi, min_aqi,
     avg_pm25, avg_co2, dominant_risk, reading_count)
VALUES
    (source.city, source.report_date, source.avg_aqi, source.max_aqi,
     source.min_aqi, source.avg_pm25, source.avg_co2,
     source.dominant_risk, source.reading_count);