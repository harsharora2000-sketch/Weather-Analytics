
from datetime import datetime
import requests
import csv
import os

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


# Five Indian cities with latitude and longitude
CITIES = {
    "Bengaluru": (12.9716, 77.5946),
    "Mumbai": (19.0760, 72.8777),
    "Delhi": (28.6139, 77.2090),
    "Chennai": (13.0827, 80.2707),
    "Hyderabad": (17.3850, 78.4867)
}

API_URL = "https://api.open-meteo.com/v1/forecast"

OUTPUT_FILE = "/opt/airflow/data/weather_forecast.csv"


# TASK 1: Extract weather data
def extract_forecast():

    records = []

    for city, coordinates in CITIES.items():

        latitude, longitude = coordinates

        params = {
            "latitude": latitude,
            "longitude": longitude,
            "daily": [
                "temperature_2m_max",
                "temperature_2m_min",
                "precipitation_sum",
                "wind_speed_10m_max"
            ],
            "forecast_days": 7,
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
                "temperature_max": daily["temperature_2m_max"][i],
                "temperature_min": daily["temperature_2m_min"][i],
                "precipitation": daily["precipitation_sum"][i],
                "wind_speed_max": daily["wind_speed_10m_max"][i]
            })

    return records


# TASK 2: Validate the extracted data
def validate_forecast(ti):

    records = ti.xcom_pull(task_ids="extract_forecast")

    if not records:
        raise ValueError("No forecast data received")

    required_columns = [
        "city",
        "date",
        "temperature_max",
        "temperature_min",
        "precipitation",
        "wind_speed_max"
    ]

    for record in records:
        for column in required_columns:
            if column not in record:
                raise ValueError(f"Missing column: {column}")

    print("Forecast records validated:", len(records))

    return records


# TASK 3: Generate CSV file
def save_forecast(ti):

    records = ti.xcom_pull(task_ids="validate_forecast")

    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "city",
                "date",
                "temperature_max",
                "temperature_min",
                "precipitation",
                "wind_speed_max"
            ]
        )

        writer.writeheader()
        writer.writerows(records)

    print("CSV generated successfully:", OUTPUT_FILE)


# DEFINE AIRFLOW DAG
with DAG(
    dag_id="weather_forecast_dag",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["weather", "forecast"]
) as dag:

    task1 = PythonOperator(
        task_id="extract_forecast",
        python_callable=extract_forecast
    )

    task2 = PythonOperator(
        task_id="validate_forecast",
        python_callable=validate_forecast
    )

    task3 = PythonOperator(
        task_id="save_forecast",
        python_callable=save_forecast
    )

    task1 >> task2 >> task3
