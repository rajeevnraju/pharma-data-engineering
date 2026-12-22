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


def reconciliation_task(
    task_id,
    command,
    writable_reports=False,
    do_xcom_push=False,
    retries=1,
):

    mounts = [
        Mount(
            source=PROJECT_ROOT,
            target="/app/pharma",
            type="bind",
            read_only=True,
        )
    ]

    if writable_reports:

        mounts.append(
            Mount(
                source=PROJECT_ROOT + "/validation/reports",
                target="/app/pharma/validation/reports",
                type="bind",
                read_only=False,
            )
        )

    return DockerOperator(
        task_id=task_id,
        image="pharma-python:1.0",
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        mount_tmp_dir=False,
        auto_remove="success",
        user="0:0",
        mounts=mounts,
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
            "exec " + command,
        ],
        do_xcom_push=do_xcom_push,
        xcom_all=False,
        retries=retries,
        execution_timeout=timedelta(minutes=30),
    )


with DAG(
    dag_id="pharma_data_reconciliation",
    description="Reconcile PostgreSQL MongoDB and Snowflake",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=[
        "pharma",
        "reconciliation",
        "data-quality",
        "audit",
    ],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    check_snowflake_connection = reconciliation_task(
        task_id="check_snowflake_connection",
        command=(
            "python -u "
            "/app/pharma/airflow/scripts/"
            "validate_snowflake_pipeline.py connection"
        ),
    )

    run_reconciliation = reconciliation_task(
        task_id="run_reconciliation",
        command=(
            "python -u "
            "/app/pharma/airflow/scripts/"
            "run_reconciliation.py"
        ),
        writable_reports=True,
        do_xcom_push=True,
        retries=0,
    )

    validate_reconciliation_audit = reconciliation_task(
        task_id="validate_reconciliation_audit",
        command=(
            "python -u "
            "/app/pharma/airflow/scripts/"
            "validate_reconciliation_audit.py "
            "'{{ ti.xcom_pull(task_ids=\"run_reconciliation\") }}'"
        ),
    )

    end = EmptyOperator(
        task_id="end"
    )

    (
        start
        >> check_snowflake_connection
        >> run_reconciliation
        >> validate_reconciliation_audit
        >> end
    )

