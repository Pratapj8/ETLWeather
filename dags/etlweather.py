import logging
from datetime import datetime
from airflow import DAG
from airflow.decorators import task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Constants
LATITUDE = "51.5074"
LONGITUDE = "-0.1278"
POST_GRES_CONN_ID = "postgres_default"
API_CONN_ID = "weather_api"

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 11, 21),   # static start_date (best practice)
}

with DAG(
    dag_id="weather_etl_pipeline",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
    description="ETL pipeline to fetch weather data and store in PostgreSQL",
) as dag:

    # -------------------------
    # EXTRACT TASK
    # -------------------------
    @task()
    def extract_weather_data():
        logging.info("🔍 Starting weather data extraction...")
        logging.info(f"Using HTTP connection ID: {API_CONN_ID}")

        http_hook = HttpHook(method="GET", http_conn_id=API_CONN_ID)

        endpoint = (
            f"/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&"
            f"current_weather=true"
        )
        logging.info(f"Sending request to Weather API endpoint: {endpoint}")

        response = http_hook.run(endpoint)
        logging.info(f"Received HTTP status: {response.status_code}")

        if response.status_code == 200:
            json_data = response.json()
            logging.info("✅ Successfully fetched weather data.")
            logging.info(f"API Response JSON: {json_data}")
            return json_data
        else:
            logging.error("❌ Failed to fetch data from API.")
            raise Exception(f"Weather API error: {response.status_code}")

    # -------------------------
    # TRANSFORM TASK
    # -------------------------
    @task()
    def transform_weather_data(weather_data):
        logging.info("🔄 Starting weather data transformation...")
        logging.info(f"Raw Weather Data: {weather_data}")

        current_weather = weather_data.get("current_weather", {})

        transformed_data = {
            "Latitude": LATITUDE,
            "Longitude": LONGITUDE,
            "temperature": current_weather.get("temperature"),
            "windspeed": current_weather.get("windspeed"),
            "winddirection": current_weather.get("winddirection"),
            "weathercode": current_weather.get("weathercode"),
            "time": current_weather.get("time"),
        }

        logging.info("📌 Transformed Weather Data:")
        for key, value in transformed_data.items():
            logging.info(f"   - {key}: {value}")

        logging.info("✅ Transformation complete.")
        return transformed_data

    # -------------------------
    # LOAD TASK
    # -------------------------
    @task()
    def load_weather_data(transformed_data):
        logging.info("⬆️ Starting data load to PostgreSQL...")
        logging.info(f"Using Postgres connection ID: {POST_GRES_CONN_ID}")
        logging.info(f"Data to insert: {transformed_data}")

        pg_hook = PostgresHook(postgres_conn_id=POST_GRES_CONN_ID)

        insert_sql = """
            INSERT INTO weather_data (
                latitude, longitude, temperature,
                windspeed, winddirection, weathercode, time
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s);
        """

        parameters = (
            transformed_data["Latitude"],
            transformed_data["Longitude"],
            transformed_data["temperature"],
            transformed_data["windspeed"],
            transformed_data["winddirection"],
            transformed_data["weathercode"],
            transformed_data["time"],
        )

        logging.info("Executing SQL INSERT...")
        logging.info(f"SQL Parameters: {parameters}")

        try:
            pg_hook.run(insert_sql, parameters=parameters)
            logging.info(
                "✅ Successfully inserted weather data into PostgreSQL.")
        except Exception as e:
            logging.error("❌ Error inserting data into PostgreSQL.")
            logging.error(str(e))
            raise

    # -------------------------
    # TASK DEPENDENCIES
    # -------------------------
    raw_data = extract_weather_data()
    transformed = transform_weather_data(raw_data)
    load_weather_data(transformed)
