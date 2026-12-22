from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.docker.operators.docker import DockerOperator

from docker.types import Mount


PROJECT_ROOT = "/home/rajeev/pharma-data-engineering"

IVY_CACHE = "/home/rajeev/aviation-data-engineering/spark/ivy-cache"

DOCKER_NETWORK = "aviation-data-engineering_default"

SPARK_IMAGE = "apache/spark:3.5.5-scala2.12-java17-python3-ubuntu"

SNOWFLAKE_PACKAGES = (
    "net.snowflake:spark-snowflake_2.12:3.1.1,"
    "net.snowflake:snowflake-jdbc:3.19.0"
)


default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def spark_task(
    task_id,
    script_name,
    snowflake=False,
    retries=1,
):

    command = [
        "/opt/spark/bin/spark-submit",
        "--master", "local[2]",
        "--driver-memory", "1g",
        "--conf", "spark.jars.ivy=/tmp/ivy",
    ]

    if snowflake:

        command.extend([
            "--packages",
            SNOWFLAKE_PACKAGES,
        ])

    command.append(
        "/app/pharma/forecasting/scripts/" + script_name
    )

    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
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
            ),
            Mount(
                source=PROJECT_ROOT + "/forecasting/output",
                target="/app/pharma/forecasting/output",
                type="bind",
                read_only=False,
            ),
            Mount(
                source=PROJECT_ROOT + "/forecasting/models",
                target="/app/pharma/forecasting/models",
                type="bind",
                read_only=False,
            ),
            Mount(
                source=IVY_CACHE,
                target="/tmp/ivy",
                type="bind",
                read_only=False,
            ),
        ],
        environment={
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONUNBUFFERED": "1",
        },
        command=command,
        retries=retries,
        execution_timeout=timedelta(minutes=45),
    )


def audit_task(task_id, arguments, push=False):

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
            ),
        ],
        environment={
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONUNBUFFERED": "1",
        },
        command=[
            "python",
            "-u",
            "/app/pharma/airflow/scripts/"
            "validate_forecast_execution.py",
        ] + arguments,
        do_xcom_push=push,
        xcom_all=False,
        execution_timeout=timedelta(minutes=10),
    )


with DAG(
    dag_id="pharma_demand_forecasting",
    description="Automated pharmaceutical demand forecasting",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    tags=["pharma", "pyspark", "forecasting", "snowflake"],
) as dag:

    start = EmptyOperator(task_id="start")

    snapshot = audit_task(
        "snapshot_forecast_executions",
        ["snapshot"],
        push=True,
    )

    check_connection = spark_task(
        "check_snowflake_connection",
        "test_snowflake_connection.py",
        snowflake=True,
    )

    prepare = spark_task(
        "prepare_forecast_data",
        "prepare_forecast_data.py",
        snowflake=True,
    )

    split = spark_task(
        "split_forecast_data",
        "split_forecast_data.py",
    )

    train = spark_task(
        "train_forecast_models",
        "train_forecast_models.py",
    )

    forecast = spark_task(
        "generate_future_forecast",
        "generate_future_forecast.py",
    )

    load = spark_task(
        "load_forecast_to_snowflake",
        "load_forecast_to_snowflake.py",
        snowflake=True,
        retries=0,
    )

    validate = audit_task(
        "validate_forecast_execution",
        [
            "validate",
            "{{ ti.xcom_pull(task_ids='snapshot_forecast_executions') }}",
        ],
    )

    end = EmptyOperator(task_id="end")

    (
        start
        >> snapshot
        >> check_connection
        >> prepare
        >> split
        >> train
        >> forecast
        >> load
        >> validate
        >> end
    )

