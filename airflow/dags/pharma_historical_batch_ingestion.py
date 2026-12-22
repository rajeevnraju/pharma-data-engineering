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
    "retry_delay": timedelta(minutes=2),
}


def create_docker_task(task_id, python_command):

    return DockerOperator(
        task_id=task_id,
        image=PYTHON_IMAGE,
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        mount_tmp_dir=False,
        auto_remove="success",
        user="0:0",
        mounts=[
            Mount(
                source=PROJECT_ROOT,
                target="/app/pharma",
                type="bind",
                read_only=True,
            )
        ],
        environment={
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONUNBUFFERED": "1",
        },
        command=[
            "/bin/sh",
            "-c",
            "set -e; "
            "set -a; "
            ". /app/pharma/airflow/config/batch.env; "
            "set +a; "
            "cd /app/pharma; "
            "exec " + python_command
        ],
        execution_timeout=timedelta(minutes=30),
    )


with DAG(
    dag_id="pharma_historical_batch_ingestion",
    description="Load PostgreSQL and JSON data into MongoDB",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["pharma", "batch", "mongodb", "postgresql"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    check_source_connections = create_docker_task(
        task_id="check_source_connections",
        python_command="""python -c '
import os
import psycopg
from pymongo import MongoClient

with psycopg.connect(
    os.environ["POSTGRES_URI"],
    connect_timeout=10
) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT current_database()")
        print("PostgreSQL:", cur.fetchone())
        cur.execute("SELECT COUNT(*) FROM historical_sales")
        print("Historical sales:", cur.fetchone()[0])

with MongoClient(
    os.environ["MONGO_URI"],
    serverSelectionTimeoutMS=10000
) as client:
    client.admin.command("ping")
    print("MongoDB connection: PASS")

print("SOURCE CONNECTION VALIDATION: PASS")
'"""
    )

    load_historical_batch = create_docker_task(
        task_id="load_historical_batch",
        python_command=(
            "python -u "
            "/app/pharma/mongodb/batch_ingestion.py"
        ),
    )

    validate_mongodb_counts = create_docker_task(
        task_id="validate_mongodb_counts",
        python_command=(
            "python -u "
            "/app/pharma/airflow/scripts/"
            "validate_batch_ingestion.py"
        ),
    )

    end = EmptyOperator(
        task_id="end"
    )

    (
        start
        >> check_source_connections
        >> load_historical_batch
        >> validate_mongodb_counts
        >> end
    )

