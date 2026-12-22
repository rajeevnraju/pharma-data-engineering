from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


PROJECT_ROOT = "/home/rajeev/pharma-data-engineering"

DOCKER_NETWORK = "aviation-data-engineering_default"

PYTHON_IMAGE = "pharma-python:1.0"


default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id="pharma_environment_check",
    description="Validate pharmaceutical project environment",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["pharma", "environment", "validation"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    check_project_files = DockerOperator(
        task_id="check_project_files",
        image=PYTHON_IMAGE,
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        mount_tmp_dir=False,
        auto_remove="success",
        mounts=[
            Mount(
                source=PROJECT_ROOT,
                target="/app/pharma",
                type="bind",
                read_only=True,
            )
        ],
        command=[
            "python",
            "-c",
            """
from pathlib import Path

root = Path("/app/pharma")

required = [
    "api",
    "postgres",
    "mongodb",
    "kafka",
    "spark",
    "snowflake",
    "forecasting",
    "validation",
    "airflow",
]

missing = []

for folder in required:
    path = root / folder

    if path.is_dir():
        print(f"{folder}: PASS")
    else:
        print(f"{folder}: FAIL")
        missing.append(folder)

if missing:
    raise RuntimeError(f"Missing folders: {missing}")

print("PROJECT FILE VALIDATION: PASS")
"""
        ],
        execution_timeout=timedelta(minutes=5),
    )

    check_services = DockerOperator(
        task_id="check_services",
        image=PYTHON_IMAGE,
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        mount_tmp_dir=False,
        auto_remove="success",
        command=[
            "python",
            "-c",
            """
import socket
import requests

services = [
    ("PostgreSQL", "postgres", 5432),
    ("MongoDB", "mongodb", 27017),
    ("Kafka", "kafka", 29092),
]

failed = []

for name, host, port in services:
    try:
        with socket.create_connection(
            (host, port), timeout=10
        ):
            print(f"{name}: PASS")
    except Exception as exc:
        print(f"{name}: FAIL - {exc}")
        failed.append(name)

try:
    response = requests.get(
        "http://pharma-rest-api:5002/health",
        timeout=10,
    )

    response.raise_for_status()

    print("Pharma REST API: PASS")
    print(response.text)

except Exception as exc:
    print(f"Pharma REST API: FAIL - {exc}")
    failed.append("Pharma REST API")

if failed:
    raise RuntimeError(f"Unavailable services: {failed}")

print("SERVICE CONNECTIVITY VALIDATION: PASS")
"""
        ],
        execution_timeout=timedelta(minutes=5),
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> [check_project_files, check_services] >> end

