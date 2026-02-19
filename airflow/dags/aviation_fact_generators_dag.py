import os
import sys
import json
import logging
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.append("/opt/airflow/generators")
from generate_flights import generate_flights_data
from generate_transactions import generate_transactions_data
from generate_complaints import generate_complaints_data
from generate_crews import generate_crew_data
from generate_bookings import generate_bookings_data
from generate_fuel_logs import generate_fuel_logs_data
from utils import load_json_from_minio

import boto3

# ---------- MinIO client ----------
minio_client = boto3.client(
    "s3",
    endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
    aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minio_user"),
    aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minio_password"),
)
BUCKET_NAME = os.getenv("BUCKET_NAME", "aviation-data")


def ensure_bucket():
    try:
        minio_client.head_bucket(Bucket=BUCKET_NAME)
    except minio_client.exceptions.ClientError:
        minio_client.create_bucket(Bucket=BUCKET_NAME)


# ---------- Helper ----------
def _load_from_key(key):
    """Load a previously saved JSON file from MinIO and return its 'data' list."""
    obj = minio_client.get_object(Bucket=BUCKET_NAME, Key=key)
    payload = json.loads(obj["Body"].read().decode())
    data = payload.get("data", payload)
    return data if isinstance(data, list) else [data]


# ---------- Tasks ----------
def run_flights(**kwargs):
    ensure_bucket()

    routes = load_json_from_minio(minio_client, BUCKET_NAME, "raw/routes/")
    airplanes = load_json_from_minio(minio_client, BUCKET_NAME, "raw/airplanes/")

    flights = generate_flights_data(routes, airplanes, num_records=10)

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
    key = f"raw/flights/flights_{ts}.json"

    minio_client.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=json.dumps(flights, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Flights → {key}")
    return key


def run_crews(**kwargs):
    ensure_bucket()
    ti = kwargs["ti"]
    flights_key = ti.xcom_pull(task_ids="generate_flights")

    flights = _load_from_key(flights_key)
    employees = load_json_from_minio(minio_client, BUCKET_NAME, "raw/employees/")

    crews = generate_crew_data(flights, employees)

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
    key = f"raw/crews/crews_{ts}.json"

    minio_client.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=json.dumps(crews, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Crews → {key}")
    return key


def run_transactions(**kwargs):
    ensure_bucket()
    ti = kwargs["ti"]
    flights_key = ti.xcom_pull(task_ids="generate_flights")

    flights = _load_from_key(flights_key)
    services = load_json_from_minio(minio_client, BUCKET_NAME, "raw/services/")

    transactions = generate_transactions_data(flights, services, transactions_per_flight=5)

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
    key = f"raw/transactions/transactions_{ts}.json"

    minio_client.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=json.dumps(transactions, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Transactions → {key}")
    return key


def run_complaints(**kwargs):
    ti = kwargs["ti"]
    flights_key = ti.xcom_pull(task_ids="generate_flights")
    trans_key = ti.xcom_pull(task_ids="generate_transactions")

    if not flights_key or not trans_key:
        raise ValueError("Missing XCom values for flights or transactions")

    flights = _load_from_key(flights_key)
    transactions = _load_from_key(trans_key)

    complaints = generate_complaints_data(flights, transactions)

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
    key = f"raw/complaints/complaints_{ts}.json"

    minio_client.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=json.dumps(complaints, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Complaints → {key}")
    return key


def run_bookings(**kwargs):
    ensure_bucket()
    ti = kwargs["ti"]
    flights_key = ti.xcom_pull(task_ids="generate_flights")

    flights = _load_from_key(flights_key)

    bookings = generate_bookings_data(flights)

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
    key = f"raw/bookings/bookings_{ts}.json"

    minio_client.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=json.dumps(bookings, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Bookings → {key}")
    return key


def run_fuel_logs(**kwargs):
    ensure_bucket()
    ti = kwargs["ti"]
    flights_key = ti.xcom_pull(task_ids="generate_flights")

    flights = _load_from_key(flights_key)

    fuel_logs = generate_fuel_logs_data(flights)

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
    key = f"raw/fuel_logs/fuel_logs_{ts}.json"

    minio_client.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=json.dumps(fuel_logs, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Fuel logs → {key}")
    return key


# ---------- DAG ----------
with DAG(
    dag_id="aviation_fact_generators",
    schedule_interval="0 * * * *",   # every hour
    start_date=datetime(2025, 10, 1),
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["aviation", "fact"],
) as dag:

    t_flights = PythonOperator(task_id="generate_flights",      python_callable=run_flights)
    t_crews = PythonOperator(task_id="generate_crews",          python_callable=run_crews)
    t_transactions = PythonOperator(task_id="generate_transactions", python_callable=run_transactions)
    t_complaints = PythonOperator(task_id="generate_complaints", python_callable=run_complaints)
    t_bookings = PythonOperator(task_id="generate_bookings",    python_callable=run_bookings)
    t_fuel_logs = PythonOperator(task_id="generate_fuel_logs",  python_callable=run_fuel_logs)

    # Dependency graph:
    #   flights → transactions → complaints
    #   flights → crews
    #   flights → bookings
    #   flights → fuel_logs
    t_flights >> t_transactions >> t_complaints
    t_flights >> t_crews
    t_flights >> t_bookings
    t_flights >> t_fuel_logs
