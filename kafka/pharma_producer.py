import os
import json
import time
from pathlib import Path

import requests
from confluent_kafka import Producer


API_URL = os.getenv(
    "API_URL",
    "http://pharma-rest-api:5002/api/events"
)

KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP",
    "kafka:29092"
)

POLL_INTERVAL = int(
    os.getenv("POLL_INTERVAL", "5")
)

BATCH_SIZE = 100

CHECKPOINT_FILE = (
    Path(__file__).resolve().parent
    / "checkpoints"
    / "producer_checkpoint.json"
)


TOPIC_MAPPING = {
    "MEDICINE_SALE":
        "pharma-sales-raw",

    "INSURANCE_CLAIM":
        "pharma-claims-raw",

    "COPAY_ASSISTANCE":
        "pharma-copay-raw",

    "INSURANCE_REIMBURSEMENT":
        "pharma-reimbursements-raw",

    "INVENTORY_UPDATE":
        "pharma-inventory-raw",

    "PRESCRIPTION_STATUS":
        "pharma-prescriptions-raw"
}


producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "client.id": "pharma-event-producer",
    "acks": "all",
    "enable.idempotence": True,
    "compression.type": "gzip",
    "linger.ms": 100,
    "delivery.timeout.ms": 30000
})


def load_checkpoint():

    if CHECKPOINT_FILE.exists():

        with open(CHECKPOINT_FILE) as file:
            data = json.load(file)

        return int(data["last_event_id"])

    return 0


def save_checkpoint(event_id):

    CHECKPOINT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporary_file = CHECKPOINT_FILE.with_suffix(
        ".tmp"
    )

    with open(temporary_file, "w") as file:

        json.dump({
            "last_event_id": event_id
        }, file)

        file.flush()
        os.fsync(file.fileno())

    temporary_file.replace(CHECKPOINT_FILE)


def fetch_events(after_id):

    response = requests.get(
        API_URL,
        params={
            "after_id": after_id,
            "limit": BATCH_SIZE
        },
        timeout=30
    )

    response.raise_for_status()

    return response.json()


def publish_events(events):

    delivery_errors = []

    def delivery_callback(error, message):

        if error is not None:

            delivery_errors.append(str(error))

            print(
                f"Delivery failed: {error}",
                flush=True
            )

        else:

            print(
                f"Delivered | "
                f"Topic: {message.topic()} | "
                f"Partition: {message.partition()} | "
                f"Offset: {message.offset()}",
                flush=True
            )

    for event in events:

        event_type = event.get("event_type")

        topic = TOPIC_MAPPING.get(
            event_type,
            "pharma-events-invalid"
        )

        key = str(
            event.get("transaction_id")
            or event["event_id"]
        )

        message = json.dumps(
            event,
            default=str
        )

        while True:

            try:

                producer.produce(
                    topic=topic,
                    key=key.encode("utf-8"),
                    value=message.encode("utf-8"),
                    callback=delivery_callback
                )

                break

            except BufferError:

                producer.poll(1)

        producer.poll(0)

    remaining = producer.flush(60)

    if remaining or delivery_errors:

        raise RuntimeError(
            "Kafka delivery incomplete. "
            "Checkpoint will not advance."
        )


def main():

    last_event_id = load_checkpoint()

    print("=" * 60)
    print("PHARMACEUTICAL KAFKA PRODUCER")
    print("=" * 60)

    print(f"REST API: {API_URL}")
    print(f"Kafka: {KAFKA_BOOTSTRAP}")
    print(f"Starting event ID: {last_event_id}")

    while True:

        try:

            response = fetch_events(
                last_event_id
            )

            events = response["events"]

            if not events:

                print(
                    "No new events. Waiting...",
                    flush=True
                )

                time.sleep(POLL_INTERVAL)
                continue

            print(
                f"\nFetched {len(events)} events",
                flush=True
            )

            publish_events(events)

            next_event_id = int(
                events[-1]["event_id"]
            )

            save_checkpoint(next_event_id)

            last_event_id = next_event_id

            print(
                f"Checkpoint saved: {last_event_id}",
                flush=True
            )

            if not response.get("has_more"):
                time.sleep(POLL_INTERVAL)

        except KeyboardInterrupt:

            print("Producer stopped")
            producer.flush(10)
            break

        except Exception as error:

            print(
                f"Pipeline error: {error}",
                flush=True
            )

            time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
