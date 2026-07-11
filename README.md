# Smart City AQI

This project simulates IoT air-quality readings, fetches public AQI data, and prepares an ETL pipeline for dashboarding.

## Project Structure
- `iot_simulator.py` - Generate simulated sensor readings
- `openaq_fetcher.py` - Fetch public AQI data from OpenAQ
- `etl_pipeline.py` - Merge and transform data
- `snowflake_schema.sql` - Snowflake table definition
- `dashboard.py` - Streamlit dashboard starter

## Setup
1. Create a virtual environment
2. Install dependencies: `pip install -r requirements.txt`
3. Copy `.env.example` to `.env` and fill in your Snowflake/OpenAQ values:
   - `SNOWFLAKE_ACCOUNT`
   - `SNOWFLAKE_USER`
   - `SNOWFLAKE_PASSWORD`
   - `SNOWFLAKE_WAREHOUSE`
   - `SNOWFLAKE_DATABASE`
   - `SNOWFLAKE_ROLE`
   - `OPENAQ_API_KEY` (optional)
4. Run the scripts as needed
