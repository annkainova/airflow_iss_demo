"""Каждые 30 минут забирает положение МКС из открытого API и пишет в PostgreSQL."""
from datetime import datetime, timedelta, timezone

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

API_URL = "http://api.open-notify.org/iss-now.json"


def fetch_iss():
    """Шаг 1: отправить запрос в API и вернуть сырой ответ."""
    response = requests.get(API_URL, timeout=10)
    response.raise_for_status()
    return response.json()


def parse_iss(ti):
    """Шаг 2: достать из ответа время и координаты."""
    raw = ti.xcom_pull(task_ids="fetch_iss")
    return {
        "ts": datetime.fromtimestamp(raw["timestamp"], tz=timezone.utc).isoformat(),
        "latitude": float(raw["iss_position"]["latitude"]),
        "longitude": float(raw["iss_position"]["longitude"]),
    }


def load_iss(ti):
    """Шаг 3: вставить строку в таблицу iss_position."""
    row = ti.xcom_pull(task_ids="parse_iss")
    PostgresHook(postgres_conn_id="analytics_pg").run(
        "INSERT INTO iss_position (ts, latitude, longitude) VALUES (%s, %s, %s)",
        parameters=(row["ts"], row["latitude"], row["longitude"]),
    )


with DAG(
    dag_id="iss_position",
    description="Положение МКС: API -> разбор -> PostgreSQL",
    schedule="*/30 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["otus"],
) as dag:
    fetch = PythonOperator(task_id="fetch_iss", python_callable=fetch_iss)
    parse = PythonOperator(task_id="parse_iss", python_callable=parse_iss)
    load = PythonOperator(task_id="load_iss", python_callable=load_iss)

    fetch >> parse >> load
