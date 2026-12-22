from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.docker.operators.docker import DockerOperator

from docker.types import Mount


PROJECT_ROOT = "/home/rajeev/pharma-data-engineering"

DOCKER_NETWORK = "aviation-data-engineering_default"


default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def snowflake_task(task_id, validation_stage):

    return DockerOperator(
        task_id=task_id,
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
            "python",
            "-u",
            "/app/pharma/airflow/scripts/"
            "validate_snowflake_pipeline.py",
            validation_stage,
        ],
        execution_timeout=timedelta(minutes=15),
    )


with DAG(
    dag_id="pharma_snowflake_validation",
    description="Validate pharmaceutical Snowflake pipeline",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    is_paused_upon_creation=True,
    tags=["pharma", "snowflake", "validation"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    check_connection = snowflake_task(
        "check_snowflake_connection",
        "connection",
    )

    check_snowpipe = snowflake_task(
        "check_snowpipe",
        "snowpipe",
    )

    check_data_layers = snowflake_task(
        "check_data_layers",
        "data_layers",
    )

    check_streams_tasks = snowflake_task(
        "check_streams_tasks",
        "streams_tasks",
    )

    end = EmptyOperator(
        task_id="end"
    )

    start >> check_connection

    check_connection >> [
        check_snowpipe,
        check_data_layers,
        check_streams_tasks,
    ] >> end

