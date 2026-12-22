import os
import sys
from datetime import datetime, timezone

import requests
import psycopg

from pymongo import MongoClient
from confluent_kafka.admin import AdminClient


results = []


def check(name, function):

    try:
        details = function()

        results.append({
            "component": name,
            "status": "PASS",
            "details": str(details),
        })

        print(f"{name}: PASS - {details}")

    except Exception as exc:

        results.append({
            "component": name,
            "status": "FAIL",
            "details": str(exc),
        })

        print(f"{name}: FAIL - {exc}")


def check_postgres():

    with psycopg.connect(
        os.environ["POSTGRES_URI"],
        connect_timeout=10,
    ) as conn:

        with conn.cursor() as cur:

            cur.execute("SELECT current_database()")

            database = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM historical_sales")

            count = cur.fetchone()[0]

    return {
        "database": database,
        "historical_sales": count,
    }


def check_api():

    response = requests.get(
        "http://pharma-rest-api:5002/health",
        timeout=10,
    )

    response.raise_for_status()

    return {
        "http_status": response.status_code,
        "response": response.text,
    }


def check_kafka():

    admin = AdminClient({
        "bootstrap.servers": "kafka:29092"
    })

    metadata = admin.list_topics(timeout=15)

    expected_topics = [
        "pharma-sales-raw",
        "pharma-claims-raw",
        "pharma-copay-raw",
        "pharma-reimbursements-raw",
        "pharma-inventory-raw",
        "pharma-prescriptions-raw",
        "pharma-events-processed",
        "pharma-events-invalid",
        "pharma-business-alerts",
    ]

    missing = [
        topic for topic in expected_topics
        if topic not in metadata.topics
    ]

    if missing:
        raise RuntimeError(
            f"Missing Kafka topics: {missing}"
        )

    unavailable = [
        topic for topic in expected_topics
        if metadata.topics[topic].error
        or not metadata.topics[topic].partitions
        or any(
            p.error or p.leader < 0
            for p in metadata.topics[topic].partitions.values()
        )
    ]

    if unavailable:
        raise RuntimeError(
            f"Unavailable Kafka topics: {unavailable}"
        )

    return {
        "brokers": len(metadata.brokers),
        "required_topics": len(expected_topics),
        "available_topics": len(expected_topics),
    }


def check_connector(connector_name):

    url = (
        "http://aviation-kafka-connect:8083"
        f"/connectors/{connector_name}/status"
    )

    response = requests.get(url, timeout=15)

    response.raise_for_status()

    status = response.json()

    connector_state = status["connector"]["state"]

    tasks = status.get("tasks", [])

    task_states = [
        task["state"] for task in tasks
    ]

    if (
        connector_state != "RUNNING"
        or not tasks
        or any(state != "RUNNING" for state in task_states)
    ):
        raise RuntimeError(
            f"Connector={connector_state}, Tasks={task_states}"
        )

    return {
        "connector_state": connector_state,
        "task_states": task_states,
    }


def check_mongodb():

    with MongoClient(
        os.environ["MONGO_URI"],
        serverSelectionTimeoutMS=10000,
    ) as client:

        client.admin.command("ping")

        db = client["pharma_db"]

        return {
            "business_events":
                db.business_events.count_documents({}),
            "transaction_alerts":
                db.transaction_alerts.count_documents({}),
        }


print("=" * 75)
print("PHARMA STREAMING PIPELINE HEALTH CHECK")
print(datetime.now(timezone.utc).isoformat())
print("=" * 75)


check("PostgreSQL", check_postgres)

check("REST API", check_api)

check("Kafka Broker and Topics", check_kafka)

check(
    "MongoDB Events Sink",
    lambda: check_connector(
        "pharma-events-mongodb-sink"
    ),
)

check(
    "MongoDB Alerts Sink",
    lambda: check_connector(
        "pharma-alerts-mongodb-sink"
    ),
)

check("MongoDB", check_mongodb)


passed = sum(
    result["status"] == "PASS"
    for result in results
)

failed = len(results) - passed


print("=" * 75)
print(f"Total checks : {len(results)}")
print(f"Passed       : {passed}")
print(f"Failed       : {failed}")
print("=" * 75)


if failed:
    print("STREAMING PIPELINE HEALTH: FAIL")
    sys.exit(1)

print("STREAMING PIPELINE HEALTH: PASS")

