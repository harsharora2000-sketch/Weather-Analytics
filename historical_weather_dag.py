
from datetime import datetime
import requests
import csv
import os

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


# Five Indian cities and their coordinates
CITIES = {
    "Bengaluru": (12.9716, 77.5946),
    "Mumbai": (19.0760, 72.8777),
    "Delhi": (28.6139, 77.2090),
    "Chennai": (13.0827, 80.2707),
    "Hyderabad": (17.3850, 78.4867)
}

API_URL = "https://archive-api.open-meteo.com/v1/archive"

OUTPUT_FILE = "/opt/airflow/data/historical_weather.csv"

START_DATE = "2025-12-01"
END_DATE = "2025-12-07"


# TASK 1: Extract historical weather
def extract_historical_weather():

    records = []

    for city, coordinates in CITIES.items():

        latitude, longitude = coordinates

        params = {
            "latitude": latitude,
            "longitude": longitude,
            "start_date": START_DATE,
            "end_date": END_DATE,
            "daily": [
                "temperature_2m_mean",
                "relative_humidity_2m_mean",
                "precipitation_sum",
                "wind_speed_10m_max"
            ],
            "timezone": "Asia/Kolkata"
        }

        response = requests.get(
            API_URL,
            params=params,
            timeout=30
        )

        response.raise_for_status()

        data = response.json()
        daily = data["daily"]

        for i in range(len(daily["time"])):

            records.append({
                "city": city,
                "date": daily["time"][i],
                "temperature_mean": daily["temperature_2m_mean"][i],
                "humidity_mean": daily["relative_humidity_2m_mean"][i],
                "precipitation_sum": daily["precipitation_sum"][i],
                "wind_speed_max": daily["wind_speed_10m_max"][i]
            })

    return records


# TASK 2: Validate historical data
def validate_historical_weather(ti):

    records = ti.xcom_pull(
        task_ids="extract_historical_weather"
    )

    if not records:
        raise ValueError("No historical weather data received")

    required_columns = [
        "city",
        "date",
        "temperature_mean",
        "humidity_mean",
        "precipitation_sum",
        "wind_speed_max"
    ]

    for record in records:
        for column in required_columns:
            if column not in record:
                raise ValueError(f"Missing column: {column}")

    print("Historical records validated:", len(records))

    return records


# TASK 3: Generate historical CSV
def save_historical_weather(ti):

    records = ti.xcom_pull(
        task_ids="validate_historical_weather"
    )

    os.makedirs(
        os.path.dirname(OUTPUT_FILE),
        exist_ok=True
    )

    with open(
        OUTPUT_FILE,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "city",
                "date",
                "temperature_mean",
                "humidity_mean",
                "precipitation_sum",
                "wind_speed_max"
            ]
        )

        writer.writeheader()
        writer.writerows(records)

    print("Historical CSV generated:", OUTPUT_FILE)


# DEFINE AIRFLOW DAG
with DAG(
    dag_id="historical_weather_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["weather", "historical"]
) as dag:

    task1 = PythonOperator(
        task_id="extract_historical_weather",
        python_callable=extract_historical_weather
    )

    task2 = PythonOperator(
        task_id="validate_historical_weather",
        python_callable=validate_historical_weather
    )

    task3 = PythonOperator(
        task_id="save_historical_weather",
        python_callable=save_historical_weather
    )

    task1 >> task2 >> task3
