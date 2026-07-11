"""
Smart City AQI Dashboard — Streamlit
Queries Snowflake Gold + Silver layers for real-time air quality insights.
Run: streamlit run dashboard.py
"""
import csv
import os
import subprocess
import sys
from importlib.util import find_spec

import pandas as pd
import snowflake.connector
import streamlit as st

from config import SNOWFLAKE_CONFIG, SENSORS

if find_spec("plotly") is None:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "plotly"])

import plotly.express as px


def _calculate_local_aqi(pm25):
    if pd.isna(pm25):
        return None
    breakpoints = [
        (0.0, 12.0, 0, 50),
        (12.1, 35.4, 51, 100),
        (35.5, 55.4, 101, 150),
        (55.5, 150.4, 151, 200),
        (150.5, 250.4, 201, 300),
        (250.5, 500.4, 301, 500),
    ]
    for c_lo, c_hi, i_lo, i_hi in breakpoints:
        if c_lo <= pm25 <= c_hi:
            return round(((i_hi - i_lo) / (c_hi - c_lo)) * (pm25 - c_lo) + i_lo, 1)
    return 500.0


def _categorize_local_aqi(aqi):
    if pd.isna(aqi):
        return "Unknown", "LOW"
    if aqi <= 50:
        return "Good", "LOW"
    if aqi <= 100:
        return "Moderate", "LOW"
    if aqi <= 150:
        return "Unhealthy for Sensitive", "MEDIUM"
    if aqi <= 200:
        return "Unhealthy", "HIGH"
    if aqi <= 300:
        return "Very Unhealthy", "HIGH"
    return "Hazardous", "CRITICAL"


def _normalize_timestamp(value):
    ts = pd.to_datetime(value, errors="coerce")
    if pd.isna(ts):
        return pd.NaT
    if getattr(ts, "tzinfo", None) is not None:
        return ts.tz_convert(None)
    return ts


def _build_local_aqi_frame() -> pd.DataFrame:
    path = "data/iot_readings.csv"
    if not os.path.exists(path):
        return pd.DataFrame()

    parsed_rows = []
    with open(path, "r", encoding="utf-8", errors="ignore") as handle:
        for row in csv.reader(handle):
            if not row:
                continue
            if row[0].strip().lower() == "timestamp":
                continue

            if len(row) == 6:
                timestamp, sensor_id, pm25, pm10, temperature, humidity = row
                parsed_rows.append({
                    "SENSOR_ID": sensor_id,
                    "PM25": pd.to_numeric(pm25, errors="coerce"),
                    "PM10": pd.to_numeric(pm10, errors="coerce"),
                    "CO2_PPM": None,
                    "RECORDED_AT": _normalize_timestamp(timestamp),
                })
            elif len(row) == 12:
                sensor_id, city, zone_type, pm25, pm10, co2_ppm, temperature_c, humidity_pct, wind_speed_kmh, aqi_value, severity, recorded_at = row
                parsed_rows.append({
                    "SENSOR_ID": sensor_id,
                    "PM25": pd.to_numeric(pm25, errors="coerce"),
                    "PM10": pd.to_numeric(pm10, errors="coerce"),
                    "CO2_PPM": pd.to_numeric(co2_ppm, errors="coerce"),
                    "RECORDED_AT": _normalize_timestamp(recorded_at),
                })

    if not parsed_rows:
        return pd.DataFrame()

    frame = pd.DataFrame(parsed_rows)
    sensor_to_city = {sensor["sensor_id"]: sensor["city"] for sensor in SENSORS}
    frame["CITY"] = frame["SENSOR_ID"].map(sensor_to_city).fillna("Unknown")
    frame["AQI_VALUE"] = frame["PM25"].apply(_calculate_local_aqi)
    frame["AQI_CATEGORY"], frame["HEALTH_RISK"] = zip(*frame["AQI_VALUE"].apply(_categorize_local_aqi))
    return frame

# ─── Page config ──────────────────────────────────────────────────────
st.set_page_config(
    page_title="Smart City AQI Monitor",
    page_icon="🌫️",
    layout="wide",
)

SEVERITY_COLORS = {
    "LOW":      "#28a745",  # green
    "MEDIUM":   "#ffc107",  # yellow
    "HIGH":     "#fd7e14",  # orange-red
    "CRITICAL": "#6f42c1",  # purple
}

@st.cache_resource
def get_connection():
    # If credentials are missing, immediately fall back.
    if not SNOWFLAKE_CONFIG.get("user"):
        st.session_state["snowflake_error"] = (
            "Snowflake credentials not configured. Create a .env file with "
            "SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, and SNOWFLAKE_PASSWORD."
        )
        return None

    # Snowflake can fail before any SQL runs (e.g., warehouse cannot resume due to
    # resource monitor quota). Treat any connection failure as a fallback.
    try:
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        # Lightweight sanity check; does not run the dashboard query.
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        except Exception as e:
            # Close connection to avoid holding resources while we're in fallback mode.
            try:
                conn.close()
            except Exception:
                pass
            st.session_state["snowflake_error"] = str(e)
            return None

        return conn
    except Exception as e:
        st.session_state["snowflake_error"] = str(e)
        return None


@st.cache_data(ttl=30)
def load_local_clean_data() -> pd.DataFrame:
    path = "data/aqi_clean.csv"
    if not os.path.exists(path):
        return pd.DataFrame()

    df = pd.read_csv(path)
    if df.empty:
        return df

    if "recorded_at" in df.columns:
        df["RECORDED_AT"] = pd.to_datetime(df["recorded_at"], errors="coerce")
    if "city" in df.columns:
        df["CITY"] = df["city"]
    if "sensor_id" in df.columns:
        df["SENSOR_ID"] = df["sensor_id"]
    if "pm25" in df.columns:
        df["PM25"] = df["pm25"]
    if "pm10" in df.columns:
        df["PM10"] = df["pm10"]
    if "co2_ppm" in df.columns:
        df["CO2_PPM"] = df["co2_ppm"]
    if "aqi_value" in df.columns:
        df["AQI_VALUE"] = df["aqi_value"]
    if "aqi_category" in df.columns:
        df["AQI_CATEGORY"] = df["aqi_category"]
    if "health_risk" in df.columns:
        df["HEALTH_RISK"] = df["health_risk"]

    return df


def _notify_snowflake_fallback(message: str) -> None:
    # Uses Streamlit session state to avoid spamming warnings across reruns.
    if "snowflake_error" not in st.session_state or st.session_state.get("snowflake_error") != message:
        st.session_state["snowflake_error"] = message


@st.cache_data(ttl=30)
def load_city_daily() -> pd.DataFrame:
    conn = get_connection()
    if conn is None:
        df = _build_local_aqi_frame()
        if df.empty:
            return pd.DataFrame(columns=["REPORT_DATE", "CITY", "AVG_AQI", "MAX_AQI", "MIN_AQI", "AVG_PM25", "AVG_CO2", "READING_COUNT"])

        df = df.copy()
        if "RECORDED_AT" in df.columns:
            df["REPORT_DATE"] = pd.to_datetime(df["RECORDED_AT"]).dt.date
        else:
            df["REPORT_DATE"] = pd.Timestamp.today().date()
        daily = df.groupby("CITY", as_index=False).agg(
            AVG_AQI=("AQI_VALUE", "mean"),
            MAX_AQI=("AQI_VALUE", "max"),
            MIN_AQI=("AQI_VALUE", "min"),
            AVG_PM25=("PM25", "mean"),
            AVG_CO2=("CO2_PPM", "mean"),
            READING_COUNT=("AQI_VALUE", "size"),
        )
        daily["REPORT_DATE"] = pd.Timestamp.today().date()
        return daily

    try:
        df = pd.read_sql("SELECT * FROM ANALYTICS.CITY_DAILY ORDER BY report_date DESC", conn)
        return df
    except Exception as e:
        _notify_snowflake_fallback(str(e))
        df = _build_local_aqi_frame()
        if df.empty:
            return pd.DataFrame(columns=["REPORT_DATE", "CITY", "AVG_AQI", "MAX_AQI", "MIN_AQI", "AVG_PM25", "AVG_CO2", "READING_COUNT"])

        df = df.copy()
        if "RECORDED_AT" in df.columns:
            df["REPORT_DATE"] = pd.to_datetime(df["RECORDED_AT"]).dt.date
        else:
            df["REPORT_DATE"] = pd.Timestamp.today().date()
        daily = df.groupby("CITY", as_index=False).agg(
            AVG_AQI=("AQI_VALUE", "mean"),
            MAX_AQI=("AQI_VALUE", "max"),
            MIN_AQI=("AQI_VALUE", "min"),
            AVG_PM25=("PM25", "mean"),
            AVG_CO2=("CO2_PPM", "mean"),
            READING_COUNT=("AQI_VALUE", "size"),
        )
        daily["REPORT_DATE"] = pd.Timestamp.today().date()
        return daily

@st.cache_data(ttl=30)
def load_recent_readings(hours: int = 6) -> pd.DataFrame:
    conn = get_connection()
    if conn is None:
        df = _build_local_aqi_frame()
        if df.empty:
            return pd.DataFrame()
        df = df.copy()
        if "RECORDED_AT" in df.columns:
            cutoff = pd.Timestamp.now() - pd.Timedelta(hours=hours)
            df = df[df["RECORDED_AT"] >= cutoff]
        return df.sort_values("RECORDED_AT", ascending=False)

    sql = f"""
        SELECT source, city, sensor_id, pm25, pm10, co2_ppm,
               aqi_value, aqi_category, health_risk,
               recorded_at
        FROM CLEAN.AQI_CLEAN
        WHERE recorded_at >= DATEADD(HOUR, -{hours}, CURRENT_TIMESTAMP())
        ORDER BY recorded_at DESC
    """
    try:
        return pd.read_sql(sql, conn)
    except Exception as e:
        _notify_snowflake_fallback(str(e))
        df = _build_local_aqi_frame()
        if df.empty:
            return pd.DataFrame()
        df = df.copy()
        if "RECORDED_AT" in df.columns:
            cutoff = pd.Timestamp.now() - pd.Timedelta(hours=hours)
            df = df[df["RECORDED_AT"] >= cutoff]
        return df.sort_values("RECORDED_AT", ascending=False)

# ─── Title ────────────────────────────────────────────────────────────
st.title("🌫️ Smart City Air Quality Monitoring")
st.markdown("Real-time AQI across **Karachi • Lahore • Islamabad • Peshawar • Multan**")
st.caption("Data: IoT Simulator + OpenAQ V3 • Local fallback mode when Snowflake is unavailable")

# ─── Load data ────────────────────────────────────────────────────────
daily_df = pd.DataFrame()
recent_df = pd.DataFrame()

try:
    daily_df = load_city_daily()
except Exception as e:
    st.session_state["snowflake_error"] = f"Daily load failed: {e}"
    daily_df = pd.DataFrame(columns=["REPORT_DATE", "CITY", "AVG_AQI", "MAX_AQI", "MIN_AQI", "AVG_PM25", "AVG_CO2", "READING_COUNT"])

try:
    recent_df = load_recent_readings(6)
except Exception as e:
    st.session_state["snowflake_error"] = f"Recent readings load failed: {e}"
    recent_df = pd.DataFrame()

snowflake_error = st.session_state.get("snowflake_error")
if snowflake_error:
    st.warning("Snowflake unavailable: " + snowflake_error)

if daily_df.empty:
    st.warning("No data yet. Run the simulator and ETL pipeline first.")
    st.stop()

# ─── Metric Cards ─────────────────────────────────────────────────────
latest_date = daily_df["REPORT_DATE"].max()
today = daily_df[daily_df["REPORT_DATE"] == latest_date]

col1, col2, col3, col4 = st.columns(4)

if not today.empty:
    worst_city = today.loc[today["AVG_AQI"].idxmax()]
    total_readings = int(today["READING_COUNT"].sum())
    critical_pct = 0
    if not recent_df.empty and "HEALTH_RISK" in recent_df.columns:
        critical_count = (recent_df["HEALTH_RISK"] == "CRITICAL").sum()
        critical_pct = round(critical_count / len(recent_df) * 100, 1) if len(recent_df) > 0 else 0

    col1.metric("🏆 Highest AQI City", f"{worst_city['CITY']}", f"{worst_city['AVG_AQI']:.0f} AQI")
    col2.metric("📊 Total Readings (today)", f"{total_readings:,}")
    col3.metric("⚠️ % Critical Readings", f"{critical_pct}%")
    col4.metric("📅 Report Date", str(latest_date))

st.divider()

# ─── Chart 1: Bar chart — Avg AQI per city ────────────────────────────
st.subheader("📊 Average AQI per City")
fig_bar = px.bar(
    today.sort_values("AVG_AQI", ascending=True),
    x="CITY", y="AVG_AQI",
    color="AVG_AQI",
    color_continuous_scale=["green","yellow","orange","red","purple"],
    text="AVG_AQI",
    labels={"AVG_AQI": "Average AQI", "CITY": "City"},
    title=f"Average AQI by City — {latest_date}",
)
fig_bar.update_traces(texttemplate="%{text:.0f}", textposition="outside")
st.plotly_chart(fig_bar, use_container_width=True)

# ─── Chart 2: Line chart — AQI trend over time ────────────────────────
st.subheader("📈 AQI Trend — Last 6 Hours (per sensor/city)")
if not recent_df.empty:
    recent_df["RECORDED_AT"] = pd.to_datetime(recent_df["RECORDED_AT"])
    # Group by city for cleaner visualization
    trend = recent_df.groupby([
        pd.Grouper(key="RECORDED_AT", freq="5min"), "CITY"
    ])["AQI_VALUE"].mean().reset_index()

    fig_line = px.line(
        trend, x="RECORDED_AT", y="AQI_VALUE", color="CITY",
        labels={"AQI_VALUE": "AQI Value", "RECORDED_AT": "Time", "CITY": "City"},
        title="AQI Trend Over Time",
    )
    fig_line.add_hrect(y0=0, y1=50, line_width=0, fillcolor="green", opacity=0.1)
    fig_line.add_hrect(y0=51, y1=100, line_width=0, fillcolor="yellow", opacity=0.1)
    fig_line.add_hrect(y0=101, y1=150, line_width=0, fillcolor="orange", opacity=0.1)
    fig_line.add_hrect(y0=151, y1=200, line_width=0, fillcolor="red", opacity=0.1)
    st.plotly_chart(fig_line, use_container_width=True)
else:
    st.info("No recent readings available. Ensure simulator is running.")

# ─── Chart 3: City comparison over multiple days ──────────────────────
st.subheader("📅 Daily AQI Comparison Across Cities")
fig_multi = px.line(
    daily_df, x="REPORT_DATE", y="AVG_AQI", color="CITY",
    markers=True,
    labels={"AVG_AQI": "Average AQI", "REPORT_DATE": "Date", "CITY": "City"},
    title="Daily Average AQI Trend",
)
st.plotly_chart(fig_multi, use_container_width=True)

# ─── Data table with severity badges ──────────────────────────────────
st.subheader("📋 Latest Readings with Severity Badges")
if not recent_df.empty:
    display_cols = ["CITY","SENSOR_ID","PM25","AQI_VALUE","AQI_CATEGORY","HEALTH_RISK","RECORDED_AT"]
    display_cols = [c for c in display_cols if c in recent_df.columns]
    st.dataframe(
        recent_df[display_cols].head(50),
        use_container_width=True,
        height=400,
    )

    # Severity badge legend
    st.markdown("### Severity Legend")
    badge_cols = st.columns(4)
    for i, (risk, color) in enumerate(SEVERITY_COLORS.items()):
        badge_cols[i].markdown(
            f"<div style='background:{color};color:white;padding:10px;"
            f"border-radius:8px;text-align:center;font-weight:bold;'>"
            f"{risk}</div>",
            unsafe_allow_html=True,
        )

# ─── Gold layer raw data ──────────────────────────────────────────────
with st.expander("🔍 Gold Layer — CITY_DAILY (raw data)"):
    st.dataframe(daily_df, use_container_width=True)

# ─── Auto-refresh ─────────────────────────────────────────────────────
st.caption("🔄 Data auto-refreshes every 30 seconds")