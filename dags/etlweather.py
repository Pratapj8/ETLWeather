from airflow import DAG
# Read from API (http request)
# hooks 
from airflow.providers.https.hooks.http import HttpHook 
# hooks can differentiate , example: HttpHook, S3Hook, MySqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task, dag
from airflow.utils.dates import days_ago
import requests
import json


# Latitude and Longitude of the city (london in this case)
LATITUDE = '51.5074'
LONGITUDE = '-0.1278'
POST_GRES_CONN_ID = 'postgres_default' # connection id for postgres
API_CONN_ID = 'weather_api' # connection id for weather api

default_args = {
    'owner': 'airflow',
    'start_date': days_ago(1),
}

# DAG
with DAG(dag_id='weather_etl_pipeline',
        default_args=default_args,
        schedule_interval='@daily',
        catchup=False) as dag:
    
    @task()
    def extract_weather_data():
        """
        Extract weather data from the API.
        """
        # Use HTTP Hook to make a GET request to the weather API
        http_hook = HttpHook(method='GET', http_conn_id=API_CONN_ID)
        
        # Build the endpoint URL with latitude and longitude
        # https://api.open-meteo.com/v1/forecast?latitude=51.5074&longitude=-0.1278&&current_weather=true
        endpoint = f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'
        
        # Make the request and return the JSON response
        response = http_hook.run(endpoint)
        
        if response.status_code != 200:
            return response.json()
        else:
            raise Exception(f"Failed to fetch weather data: {response.status_code}")
        

    @task
    def transform_weather_data(weather_data):
        """
        Transform the weather data to extract relevant information.
        """
        # Assuming weather_data is a dictionary with 'current_weather' key
        current_weather = weather_data.get('current_weather', {})
        
        # Extract relevant fields
        transformed_data = {
            'Latitude': LATITUDE,
            'Longitude': LONGITUDE,
            'temperature': current_weather.get('temperature'),
            'windspeed': current_weather.get('windspeed'),
            'winddirection': current_weather.get('winddirection'),
            'weathercode': current_weather.get('weathercode'),
            'time': current_weather.get('time')
        }
        
        return transformed_data
    
    @task
    def load_weather_data(transformed_data):
        """
        Load the transformed data into a PostgreSQL database.
        """
        # Use Postgres Hook to connect to the database
        pg_hook = PostgresHook(postgres_conn_id=POST_GRES_CONN_ID)
        
        # Define the SQL insert statement
        insert_sql = """
        INSERT INTO weather_data (latitude, longitude, temperature, windspeed, winddirection, weathercode, time)
        VALUES (%s, %s, %s, %s, %s, %s, %s);
        """
        
        # Execute the insert statement with the transformed data
        pg_hook.run(insert_sql, parameters=(
            transformed_data['Latitude'],
            transformed_data['Longitude'],
            transformed_data['temperature'],
            transformed_data['windspeed'],
            transformed_data['winddirection'],
            transformed_data['weathercode'],
            transformed_data['time']
        ))