from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
from datetime import datetime, timedelta
import requests
import json

LATITUDE = '-0.02633'
LONGITUDE = '109.34250'

POSTGRES_CONN_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

default_args = {
    'owner' : 'airflow',
    'start_date' : datetime(2025, 9, 27)
}

with DAG(dag_id = 'etl_weather_pipeline',
        default_args = default_args,
        schedule = '@daily',
        catchup = False) as dags:

    @task()
    def extract_weather_data():
        "Extract weather data from Open-Meteo API"

        # HTTP Hook to connect to the API
        http_hook = HttpHook(http_conn_id = API_CONN_ID, method = 'GET')

        # Define the endpoint and parameters
        endpoint = f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'

        # Make the request via the HTTP Hook
        response = http_hook.run(endpoint)

        # Check for a successful response
        if response.status_code != 200:
            raise Exception(f"API request failed with status code {response.status_code}")

        return response.json()

    @task()
    def transform_weather_data(weather_data):
        "Transform the extracted weather data"
        current_weather = weather_data['current_weather']
        transformed_data = {
            'latitude': LATITUDE,
            'longitude': LONGITUDE,
            'temperature': current_weather['temperature'],
            'windspeed': current_weather['windspeed'],
            'winddirection': current_weather['winddirection'],
            'weathercode': current_weather['weathercode'],
        }
        return transformed_data
    
    @task()
    def load_weather_data(transformed_data):
        "Load the transformed data into Postgres"
        postgres_hook = PostgresHook(postgres_conn_id = POSTGRES_CONN_ID)
        conn = postgres_hook.get_conn()
        cursor = conn.cursor()

        #Create Table if not exists
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS weather_data (
            latitude FLOAT,
            longitude FLOAT,
            temperature FLOAT,
            windspeed FLOAT,
            winddirection FLOAT,
            weathercode INT,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """)

        # Insert the transformed data
        cursor.execute("""
        INSERT INTO weather_data (latitude, longitude, temperature, windspeed, winddirection, weathercode)
        VALUES (%s, %s, %s, %s, %s, %s);
        """, (
            transformed_data['latitude'],
            transformed_data['longitude'],
            transformed_data['temperature'],
            transformed_data['windspeed'],
            transformed_data['winddirection'],
            transformed_data['weathercode']
        ))

        conn.commit()
        cursor.close()

    # Define the ETL pipeline
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)