"""Shared configuration loaded from environment variables."""
import os
from dotenv import load_dotenv

load_dotenv()

# OpenAQ
OPENAQ_API_KEY = os.environ.get("OPENAQ_API_KEY", "")
OPENAQ_BASE_URL = "https://api.openaq.org/v3/"

# Snowflake
SNOWFLAKE_CONFIG = {
    "account":   os.environ.get("SNOWFLAKE_ACCOUNT", ""),
    "user":      os.environ.get("SNOWFLAKE_USER", ""),
    "password":  os.environ.get("SNOWFLAKE_PASSWORD", ""),
    "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    "database":  os.environ.get("SNOWFLAKE_DATABASE", "SMART_CITY_AQI"),
    "role":      os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
}

# Sensor network specification
SENSORS = [
    {"sensor_id": "PKS_KHI_IND_01", "city": "Karachi",   "zone_type": "industrial",  "base": "high"},
    {"sensor_id": "PKS_KHI_TRF_02", "city": "Karachi",   "zone_type": "traffic",     "base": "medium-high"},
    {"sensor_id": "PKS_LHR_RES_01", "city": "Lahore",    "zone_type": "residential", "base": "medium"},
    {"sensor_id": "PKS_LHR_IND_02", "city": "Lahore",    "zone_type": "industrial",  "base": "high"},
    {"sensor_id": "PKS_ISB_PRK_01", "city": "Islamabad", "zone_type": "park",        "base": "low"},
    {"sensor_id": "PKS_ISB_TRF_02", "city": "Islamabad", "zone_type": "traffic",     "base": "medium-high"},
    {"sensor_id": "PKS_PEW_IND_01", "city": "Peshawar",  "zone_type": "industrial",  "base": "high"},
    {"sensor_id": "PKS_PEW_RES_02", "city": "Peshawar",  "zone_type": "residential", "base": "medium"},
    {"sensor_id": "PKS_MUL_TRF_01", "city": "Multan",    "zone_type": "traffic",     "base": "medium-high"},
    {"sensor_id": "PKS_MUL_PRK_02", "city": "Multan",    "zone_type": "park",        "base": "low"},
]

ZONE_BASE_RANGES = {
    "industrial":  {"pm25": (80, 120), "co2": (600, 900), "temp": (30, 42)},
    "traffic":     {"pm25": (55, 80),  "co2": (500, 700), "temp": (28, 40)},
    "residential": {"pm25": (25, 50),  "co2": (420, 500), "temp": (25, 38)},
    "park":        {"pm25": (8, 20),   "co2": (400, 430), "temp": (22, 35)},
}

CSV_PATH = "data/iot_readings.csv"