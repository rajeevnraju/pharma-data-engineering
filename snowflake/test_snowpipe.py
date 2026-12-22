import json
from pathlib import Path
from confluent_kafka import Consumer
import snowflake.connector
from snowflake.ingest import SimpleIngestManager, StagedFile

ACCOUNT = "YPEYVDG-IQ68228"
USER = "RAJEEVNARICHAN@GMAIL.COM"
KEY_PATH = "/app/pharma/snowflake/keys/rsa_key.p8"

# Step 1: Read one existing Kafka event
consumer = Consumer({
    "bootstrap.servers": "kafka:29092",
    "group.id": "pharma-snowpipe-test",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe(["pharma-events-processed"])

try:
    message = consumer.poll(30)

    if message is None:
        raise RuntimeError("No Kafka event received")

    if message.error():
        raise RuntimeError(str(message.error()))

    event = json.loads(message.value().decode("utf-8"))

    filename = (
        f"test_p{message.partition()}"
        f"_o{message.offset()}.jsonl"
    )

    print("Kafka event received")
    print("Event ID:", event["event_id"])
    print("Event type:", event["event_type"])

finally:
    consumer.close()

# Step 2: Generate JSON file
file_path = Path("/tmp") / filename

file_path.write_text(
    json.dumps(event) + "\n",
    encoding="utf-8"
)

print("JSON file created:", file_path)

# Step 3: Connect to Snowflake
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

try:
    cursor = connection.cursor()

    # Step 4: Upload file to internal stage
    cursor.execute(f"""
        PUT file://{file_path}
        @PHARMA_DB.RAW.STREAMING_STAGE/business_events/
        AUTO_COMPRESS = FALSE
        OVERWRITE = FALSE
    """)

    print("PUT result:", cursor.fetchall())

    # Step 5: Initialize Snowpipe SDK
    manager = SimpleIngestManager(
        account=ACCOUNT,
        host=f"{ACCOUNT}.snowflakecomputing.com",
        user=USER,
        pipe="PHARMA_DB.RAW.PIPE_BUSINESS_EVENTS",
        private_key=Path(KEY_PATH).read_text()
    )

    # Step 6: Submit file to Snowpipe
    response = manager.ingest_files([
        StagedFile(filename, file_path.stat().st_size)
    ])

    print("Snowpipe response:", response)

    if response.get("responseCode") != "SUCCESS":
        raise RuntimeError("Snowpipe submission failed")

    print("Snowpipe submission successful!")

finally:
    connection.close()
