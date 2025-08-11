from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task
import pendulum
import requests
import json


LATITUDE = "51.5704"
LONGITUDE = "-0.12768"
POSTGRES_CONN_ID = "postgres_default"
API_CONN_ID = "open_meteo_api"


default_args = {"owner": "airflow", "start_date": pendulum.now().subtract(days=1)}

with DAG(
    dag_id="weather_etl_pipeline",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
) as dag:

    @task
    def extract_weather_data():
        "Extracts weather data from Open-Meteo API.For extraction we will use hooks"
        "Use Http hooks to get connection details from airflow"
        http_hook = HttpHook(http_conn_id=API_CONN_ID, method="GET")

        # https://open-meteo.com//v1/forecast?{LATITUDE}&{LONGITUDE}&current_weather=true
        endpoint = f"/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true"

        # Make the request via Http hook
        response = http_hook.run(endpoint)

        if response.status_code == 200:
            return response.json()
        else:
            return Exception(
                f"Failed to fecth the weather data :{response.status_code}"
            )

    @task()
    def transform_Weather_data(weather_data):
        "For tarnsforing our weather data"
        current_weather = weather_data["current_weather"]
        transformed_data = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "temperature": current_weather["temperature"],
            "windspeed": current_weather["windspeed"],
            "winddirection": current_weather["winddirection"],
        }
        return transformed_data

    @task
    def load_weather_data(transformed_data):
        "Load Transformed data into postgreSql"
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS weather_data(
            latitude float,
            longitude float,
            temperature float,
            windspeed float,
            winddirection
        );
        """
        )

        # Insert tranformed data into weather table
        cursor.execute("""
        Insert into weather_data(latitude,longitude,temperature,windspeed,winddirection
                       ) values(%s ,%s,%s,%s,%s)""",(
                           transformed_data['latitude'],
                           transformed_data['longitude'],
                           transformed_data['temperature'],
                           transformed_data['windspeed'],
                           transformed_data['winddirection']
                       ))
        
        conn.commit()
        cursor.close()

    weather_data=extract_weather_data()
    transformed_weather_data=transform_Weather_data(weather_data)
    load_weather_data(transformed_weather_data)
