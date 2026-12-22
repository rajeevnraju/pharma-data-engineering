from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

import docker


PROJECT_ROOT = "/home/rajeev/pharma-data-engineering"

DOCKER_NETWORK = "aviation-data-engineering_default"


REQUIRED_CONTAINERS = [
    "aviation-postgres",
    "aviation-mongodb",
    "aviation-kafka",
    "aviation-kafka-connect",
    "pharma-rest-api",
    "pharma-kafka-producer",
    "pharma-spark-streaming",
    "pharma-snowflake-consumer",
]


def check_containers():

    client = docker.from_env()

    failed = []

    try:

        for name in REQUIRED_CONTAINERS:

            try:

                container = client.containers.get(name)

                container.reload()

                status = container.status

                health = (
                    container.attrs
                    .get("State", {})
                    .get("Health", {})
                    .get("Status", "not_configured")
                )

                print(
                    f"{name}: "
                    f"status={status}, "
                    f"health={health}"
                )

                if (
                    status != "running"
                    or health == "unhealthy"
                ):
                    failed.append(name)

            except docker.errors.NotFound:

                print(f"{name}: NOT FOUND")

                failed.append(name)

    finally:

        client.close()

    if failed:
        raise RuntimeError(
            f"Unavailable containers: {failed}"
        )

    print("CONTAINER STATUS VALIDATION: PASS")


default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id="pharma_streaming_health_monitor",
    description="Monitor pharmaceutical streaming pipeline",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["pharma", "streaming", "monitoring"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    validate_containers = PythonOperator(
        task_id="check_containers",
        python_callable=check_containers,
        execution_timeout=timedelta(minutes=5),
    )

    check_streaming_services = DockerOperator(
        task_id="check_streaming_services",
        image="pharma-python:1.0",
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
            "exec python -u "
            "/app/pharma/airflow/scripts/"
            "monitor_streaming_pipeline.py"
        ],
        execution_timeout=timedelta(minutes=5),
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> [
        validate_containers,
        check_streaming_services
    ] >> end

