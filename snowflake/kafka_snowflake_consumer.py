import json
import time
from pathlib import Path
from collections import defaultdict

from confluent_kafka import Consumer
import snowflake.connector
from snowflake.ingest import SimpleIngestManager, StagedFile

ACCOUNT = "YPEYVDG-IQ68228"
USER = "RAJEEVNARICHAN@GMAIL.COM"
KEY_PATH = "/app/pharma/snowflake/keys/rsa_key.p8"

BATCH_DIR = Path("/app/pharma/snowflake/batches")
BATCH_DIR.mkdir(parents=True, exist_ok=True)

BATCH_SECONDS = 60
MAX_BATCH_SIZE = 500

TOPIC_CONFIG = {
    "pharma-events-processed": {
        "stage": "STREAMING_STAGE/business_events/",
        "pipe": "PIPE_BUSINESS_EVENTS"
    },
    "pharma-business-alerts": {
        "stage": "STREAMING_STAGE/business_alerts/",
        "pipe": "PIPE_BUSINESS_ALERTS"
    },
    "pharma-events-invalid": {
        "stage": "REJECTED_STAGE/invalid_events/",
        "pipe": "PIPE_INVALID_EVENTS"
    }
}

consumer = Consumer({
    "bootstrap.servers": "kafka:29092",
    "group.id": "pharma-snowflake-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "max.poll.interval.ms": 900000
})

connection = snowflake.connector.connect(
    account=ACCOUNT,
    user=USER,
    authenticator="SNOWFLAKE_JWT",
    private_key_file=KEY_PATH,
    warehouse="COMPUTE_WH",
    database="PHARMA_DB",
    schema="RAW",
    role="SYSADMIN"
)

private_key = Path(KEY_PATH).read_text()

managers = {}

for topic, config in TOPIC_CONFIG.items():

    managers[topic] = SimpleIngestManager(
        account=ACCOUNT,
        host=f"{ACCOUNT}.snowflakecomputing.com",
        user=USER,
        pipe=f"PHARMA_DB.RAW.{config['pipe']}",
        private_key=private_key
    )

def process_batch(messages):

    grouped = defaultdict(list)

    for message in messages:
        grouped[
            (message.topic(), message.partition())
        ].append(message)

    for (topic, partition), records in grouped.items():

        config = TOPIC_CONFIG[topic]

        first_offset = records[0].offset()
        last_offset = records[-1].offset()

        filename = (
            f"{topic}_p{partition}_"
            f"{first_offset}_{last_offset}.jsonl"
        )

        file_path = BATCH_DIR / filename

        with file_path.open("w", encoding="utf-8") as f:

            for message in records:
                event = json.loads(
                    message.value().decode("utf-8")
                )

                f.write(json.dumps(event) + "\n")

        print(
            f"File generated: {filename} | "
            f"Records: {len(records)}"
        )

        with connection.cursor() as cursor:

            cursor.execute(f"""
                PUT file://{file_path}
                @PHARMA_DB.RAW.{config['stage']}
                AUTO_COMPRESS = FALSE
                OVERWRITE = FALSE
            """)

            results = cursor.fetchall()

            print("PUT result:", results)

            status_index = next(
                i for i, col in enumerate(cursor.description)
                if col[0].lower() == "status"
            )

            if not results or any(
                str(row[status_index]).upper()
                not in ("UPLOADED", "SKIPPED")
                for row in results
            ):
                raise RuntimeError("File upload failed")

        response = managers[topic].ingest_files([
            StagedFile(
                filename,
                file_path.stat().st_size
            )
        ])

        print("Snowpipe response:", response)

        if response.get("responseCode") != "SUCCESS":
            raise RuntimeError("Snowpipe submission failed")

        print(f"File submitted: {filename}")

    # Commit only after all files are submitted.
    consumer.commit(asynchronous=False)

    print(f"Kafka offsets committed: {len(messages)} events")


consumer.subscribe(list(TOPIC_CONFIG.keys()))

print("Connected to Kafka and Snowflake")
print("Continuous Snowpipe consumer started")

try:

    while True:

        batch = []
        start_time = time.monotonic()

        while (
            time.monotonic() - start_time < BATCH_SECONDS
            and len(batch) < MAX_BATCH_SIZE
        ):

            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                raise RuntimeError(str(message.error()))

            batch.append(message)

        if batch:
            process_batch(batch)
        else:
            print("Waiting for new Kafka events...")

except KeyboardInterrupt:
    print("Consumer stopped")

except Exception as error:
    print("Consumer failed:", error)
    raise

finally:
    consumer.close()
    connection.close()

