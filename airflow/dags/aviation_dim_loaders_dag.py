import os
import sys
import json
import logging
from datetime import datetime, timedelta, timezone
from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.append("/opt/airflow/generators")

from generate_airports import generate_airports_data
from generate_airlines import generate_airlines_data
from generate_airplanes import generate_airplanes_data
from generate_services import generate_services_data
from generate_routes import generate_hub_spoke_routes
from generate_employees import generate_employees_data
from generate_maintenance import generate_maintenance_data
from utils import load_json_from_minio

import boto3

# ----------------------------------------------------------------------
# MinIO client
# ----------------------------------------------------------------------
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


# ----------------------------------------------------------------------
# Tasks
# ----------------------------------------------------------------------
def upload_airports(**kwargs):
    ensure_bucket()
    data = generate_airports_data(num_records=40)
    key = f"raw/airports/airports_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    minio_client.put_object(
        Bucket=BUCKET_NAME, Key=key,
        Body=json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Airports → {key}")
    return key


def upload_airlines():
    ensure_bucket()
    # Pass full airport objects so airlines get hub_airport_id UUID FKs assigned
    airports_raw = load_json_from_minio(minio_client, BUCKET_NAME, "raw/airports/")

    data = generate_airlines_data(num_records=30, airports=airports_raw)
    key = f"raw/airlines/airlines_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    minio_client.put_object(
        Bucket=BUCKET_NAME, Key=key,
        Body=json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Airlines → {key}")
    return key


def upload_services(**kwargs):
    ensure_bucket()
    data = generate_services_data()
    key = f"raw/services/services_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    minio_client.put_object(
        Bucket=BUCKET_NAME, Key=key,
        Body=json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Services → {key}")
    return key


def upload_airplanes(**kwargs):
    ensure_bucket()
    # Pass airlines so aircraft are assigned to the correct carrier fleets
    airlines = load_json_from_minio(minio_client, BUCKET_NAME, "raw/airlines/")
    data = generate_airplanes_data(num_records=100, airlines=airlines)
    key = f"raw/airplanes/airplanes_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    minio_client.put_object(
        Bucket=BUCKET_NAME, Key=key,
        Body=json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Airplanes → {key}")
    return key


def upload_employees(**kwargs):
    ensure_bucket()
    airlines = load_json_from_minio(minio_client, BUCKET_NAME, "raw/airlines/")
    # airports required so employees are distributed across all hubs (multi-hub UUID FKs)
    airports = load_json_from_minio(minio_client, BUCKET_NAME, "raw/airports/")
    data = generate_employees_data(airlines, num_per_airline=40, airports=airports)
    key = f"raw/employees/employees_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    minio_client.put_object(
        Bucket=BUCKET_NAME, Key=key,
        Body=json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Employees → {key}")
    return key


def upload_routes(**kwargs):
    ensure_bucket()
    airports = load_json_from_minio(minio_client, BUCKET_NAME, "raw/airports/")
    airlines = load_json_from_minio(minio_client, BUCKET_NAME, "raw/airlines/")

    routes_data = generate_hub_spoke_routes(airports, airlines)

    key = f"raw/routes/routes_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    minio_client.put_object(
        Bucket=BUCKET_NAME, Key=key,
        Body=json.dumps(routes_data, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Routes → {key}")
    return key


def upload_maintenance():
    ensure_bucket()
    airplanes = load_json_from_minio(minio_client, BUCKET_NAME, "raw/airplanes/")
    data = generate_maintenance_data(airplanes)
    key = f"raw/maintenance/maintenance_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
    minio_client.put_object(
        Bucket=BUCKET_NAME, Key=key,
        Body=json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8"),
    )
    logging.info(f"Maintenance → {key}")
    return key


# ----------------------------------------------------------------------
# DAG
# ----------------------------------------------------------------------
with DAG(
    dag_id="aviation_dim_loader",
    schedule_interval="@once",
    start_date=datetime(2025, 10, 1),
    catchup=False,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["aviation", "dim"],
) as dag:

    t_airports = PythonOperator(task_id="load_airports",     python_callable=upload_airports)
    t_airlines = PythonOperator(task_id="load_airlines",     python_callable=upload_airlines)
    t_services = PythonOperator(task_id="load_services",     python_callable=upload_services)
    t_employees = PythonOperator(task_id="load_employees",   python_callable=upload_employees)
    t_airplanes = PythonOperator(task_id="load_airplanes",   python_callable=upload_airplanes)
    t_routes = PythonOperator(task_id="load_routes",         python_callable=upload_routes)
    t_maintenance = PythonOperator(task_id="load_maintenance", python_callable=upload_maintenance)

    # Dependency graph:
    #   airports → airlines → airplanes → routes
    #   airports ──────────────────────→ employees  (needs hub UUID lookups)
    #   airlines ──────────────────────→ employees
    #                         airplanes → maintenance
    #   (services is independent)
    t_airports >> t_airlines >> t_airplanes >> t_routes
    [t_airports, t_airlines] >> t_employees
    t_airplanes >> t_maintenance
    t_services
