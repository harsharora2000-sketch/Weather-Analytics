
from datetime import datetime
import requests
import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator


CITIES = {
    "Bengaluru": (12.9716, 77.5946),
    "Mumbai": (19.0760, 72.8777),
    "Delhi": (28.6139, 77.2090),
    "Chennai": (13.0827, 80.2707),
    "Hyderabad": (17.3850, 78.4867)
}


def fetch_current_weather():

    records = []

    url = "https://api.open-meteo.com/v1/forecast"

    for city, coordinates in CITIES.items():

        latitude, longitude = coordinates

        params = {
            "latitude": latitude,
            "longitude": longitude,
            "current": [
                "temperature_2m",
                "relative_humidity_2m",
                "wind_speed_10m"
            ]
        }

        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()
        current = data["current"]

        records.append({
            "city": city,
            "temperature": current["temperature_2m"],
            "humidity": current["relative_humidity_2m"],
            "wind_speed": current["wind_speed_10m"],
            "time": current["time"]
        })

    df = pd.DataFrame(records)

    df.to_csv(
        "/opt/airflow/data/current_weather.csv",
        index=False
    )

    print(df)


with DAG(
    dag_id="current_weather_dag",
    start_date=datetime(2026, 12, 6),
    schedule=None,
    catchup=False,
    tags=["weather", "api"]
) as dag:

    extract_weather = PythonOperator(
        task_id="fetch_current_weather",
        python_callable=fetch_current_weather
    )

    extract_weather
