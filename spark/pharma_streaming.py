import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DecimalType
)


KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP",
    "kafka:29092"
)

CHECKPOINT_PATH = (
    "/app/pharma/spark/checkpoints/pharma-streaming"
)

RAW_TOPICS = ",".join([
    "pharma-sales-raw",
    "pharma-claims-raw",
    "pharma-copay-raw",
    "pharma-reimbursements-raw",
    "pharma-inventory-raw",
    "pharma-prescriptions-raw"
])

PROCESSED_TOPIC = "pharma-events-processed"
INVALID_TOPIC = "pharma-events-invalid"
ALERT_TOPIC = "pharma-business-alerts"


spark = (
    SparkSession.builder
    .appName("PharmaStructuredStreaming")
    .config("spark.sql.shuffle.partitions", "3")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# Common event schema
schema = StructType([

    StructField("event_id", LongType()),
    StructField("transaction_id", StringType()),
    StructField("event_type", StringType()),
    StructField("event_timestamp", StringType()),

    StructField("patient_id", StringType()),
    StructField("pharmacy_id", StringType()),
    StructField("provider_id", StringType()),
    StructField("medicine_id", StringType()),
    StructField("medicine_name", StringType()),

    StructField("prescription_id", StringType()),
    StructField("claim_id", StringType()),
    StructField("payment_id", StringType()),
    StructField("program_id", StringType()),
    StructField("copay_program_id", StringType()),
    StructField("insurance_plan_id", StringType()),
    StructField("insurance_type", StringType()),

    StructField("quantity", IntegerType()),

    StructField("unit_price", StringType()),
    StructField("total_amount", StringType()),
    StructField("insurance_approved_amount", StringType()),
    StructField("copay_assistance_amount", StringType()),
    StructField("patient_paid_amount", StringType()),

    StructField("claim_amount", StringType()),
    StructField("approved_amount", StringType()),
    StructField("patient_responsibility", StringType()),
    StructField("assistance_amount", StringType()),
    StructField("patient_paid", StringType()),
    StructField("paid_amount", StringType()),
    StructField("outstanding_amount", StringType()),

    StructField("previous_stock", IntegerType()),
    StructField("quantity_dispensed", IntegerType()),
    StructField("available_stock", IntegerType()),
    StructField("reorder_level", IntegerType()),

    StructField("claim_status", StringType()),
    StructField("payment_status", StringType()),
    StructField("inventory_status", StringType()),
    StructField("previous_status", StringType()),
    StructField("current_status", StringType()),
    StructField("status", StringType()),
    StructField("currency", StringType())
])


# Load static medicine master data
medicines = (
    spark.read
    .option("multiLine", True)
    .json("/app/pharma/data/master/medicines.json")
    .select(
        "medicine_id",
        F.col("therapeutic_category"),
        F.col("dosage_form"),
        F.col("list_price").alias("medicine_list_price")
    )
)

medicines = F.broadcast(medicines)


# Read streaming data from Kafka
raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", RAW_TOPICS)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 5000)
    .option("failOnDataLoss", "true")
    .load()
)


# Parse Kafka JSON messages
events = (
    raw_stream
    .select(
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("timestamp").alias("kafka_timestamp")
    )
    .withColumn(
        "event",
        F.from_json("raw_json", schema)
    )
    .select(
        "event.*",
        "raw_json",
        "source_topic",
        "source_partition",
        "source_offset",
        "kafka_timestamp"
    )
    .withColumn(
        "event_timestamp",
        F.to_timestamp("event_timestamp")
    )
)


# Convert financial amounts to decimal
financial_columns = [
    "unit_price",
    "total_amount",
    "insurance_approved_amount",
    "copay_assistance_amount",
    "patient_paid_amount",
    "claim_amount",
    "approved_amount",
    "patient_responsibility",
    "assistance_amount",
    "patient_paid",
    "paid_amount",
    "outstanding_amount"
]

for column_name in financial_columns:

    events = events.withColumn(
        column_name,
        F.col(column_name).cast(DecimalType(18, 2))
    )


# Enrich events with medicine information
events = events.join(
    medicines,
    on="medicine_id",
    how="left"
)


# Data quality validation
valid_event_types = [
    "MEDICINE_SALE",
    "INSURANCE_CLAIM",
    "COPAY_ASSISTANCE",
    "INSURANCE_REIMBURSEMENT",
    "INVENTORY_UPDATE",
    "PRESCRIPTION_STATUS"
]


def required(*columns):

    condition = F.lit(True)

    for name in columns:
        condition = condition & F.col(name).isNotNull()

    return condition


sales_valid = (
    required(
        "quantity",
        "unit_price",
        "total_amount",
        "insurance_approved_amount",
        "copay_assistance_amount",
        "patient_paid_amount"
    )
    & (F.col("quantity") > 0)
    & (F.col("unit_price") > 0)
    & (F.col("insurance_approved_amount") >= 0)
    & (F.col("copay_assistance_amount") >= 0)
    & (F.col("patient_paid_amount") >= 0)
    & (
        F.col("total_amount")
        == F.col("quantity") * F.col("unit_price")
    )
    & (
        F.col("total_amount")
        == (
            F.col("insurance_approved_amount")
            + F.col("copay_assistance_amount")
            + F.col("patient_paid_amount")
        )
    )
)


claim_valid = (
    required("claim_amount", "approved_amount")
    & (F.col("claim_amount") >= 0)
    & (F.col("approved_amount") >= 0)
    & (
        F.col("approved_amount")
        <= F.col("claim_amount")
    )
)


copay_valid = (
    required(
        "assistance_amount",
        "patient_responsibility"
    )
    & (F.col("assistance_amount") >= 0)
    & (
        F.col("assistance_amount")
        <= F.col("patient_responsibility")
    )
)


reimbursement_valid = (
    required(
        "approved_amount",
        "paid_amount",
        "outstanding_amount"
    )
    & (F.col("paid_amount") >= 0)
    & (F.col("outstanding_amount") >= 0)
    & (
        F.col("approved_amount")
        == (
            F.col("paid_amount")
            + F.col("outstanding_amount")
        )
    )
)


inventory_valid = (
    required("available_stock")
    & (F.col("available_stock") >= 0)
)


prescription_valid = F.col("current_status").isin(
    "CREATED",
    "ON_HOLD",
    "OUT_OF_STOCK",
    "FULFILLED"
)


def failed(condition):

    return ~F.coalesce(condition, F.lit(False))


validated = events.withColumn(

    "validation_error",

    F.when(
        ~required(
            "event_id",
            "transaction_id",
            "event_type",
            "event_timestamp"
        ),
        "MISSING_REQUIRED_FIELDS"
    )

    .when(
        ~F.col("event_type").isin(valid_event_types),
        "UNKNOWN_EVENT_TYPE"
    )

    .when(
        (F.col("event_type") == "MEDICINE_SALE")
        & failed(sales_valid),
        "INVALID_SALE_AMOUNT"
    )

    .when(
        (F.col("event_type") == "INSURANCE_CLAIM")
        & failed(claim_valid),
        "INVALID_CLAIM_AMOUNT"
    )

    .when(
        (F.col("event_type") == "COPAY_ASSISTANCE")
        & failed(copay_valid),
        "INVALID_COPAY_AMOUNT"
    )

    .when(
        (F.col("event_type") == "INSURANCE_REIMBURSEMENT")
        & failed(reimbursement_valid),
        "INVALID_REIMBURSEMENT_AMOUNT"
    )

    .when(
        (F.col("event_type") == "INVENTORY_UPDATE")
        & failed(inventory_valid),
        "INVALID_INVENTORY"
    )

    .when(
        (F.col("event_type") == "PRESCRIPTION_STATUS")
        & failed(prescription_valid),
        "INVALID_PRESCRIPTION_STATUS"
    )

    .otherwise(F.lit(None).cast("string"))

).withColumn(
    "processing_timestamp",
    F.current_timestamp()
)


# Write a batch to Kafka
def write_to_kafka(dataframe, topic):

    output = dataframe.select(

        F.coalesce(
            F.col("transaction_id"),
            F.concat_ws(
                ":",
                "source_topic",
                "source_partition",
                "source_offset"
            )
        ).cast("string").alias("key"),

        F.to_json(
            F.struct(*dataframe.columns)
        ).alias("value")
    )

    (
        output.write
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP
        )
        .option("topic", topic)
        .save()
    )


# Process each micro-batch
def process_batch(batch_df, batch_id):

    batch_df.persist()

    try:

        total_count = batch_df.count()

        if total_count == 0:
            return

        invalid_df = batch_df.filter(
            F.col("validation_error").isNotNull()
        )

        valid_df = (
            batch_df
            .filter(F.col("validation_error").isNull())
            .dropDuplicates(["event_id"])
            .drop("raw_json", "validation_error")
            .withColumn(
                "validation_status",
                F.lit("VALID")
            )
        )

        valid_df.persist()

        try:

            valid_count = valid_df.count()
            invalid_count = invalid_df.count()

            duplicate_count = (
                total_count - valid_count - invalid_count
            )

            # Identify business alerts
            alerts = valid_df.withColumn(

                "alert_type",

                F.when(
                    (F.col("event_type") == "INVENTORY_UPDATE")
                    & (
                        F.col("available_stock")
                        <= F.col("reorder_level")
                    ),
                    "LOW_INVENTORY"
                )

                .when(
                    (F.col("event_type") == "INSURANCE_CLAIM")
                    & (F.col("claim_status") == "REJECTED"),
                    "INSURANCE_CLAIM_REJECTED"
                )

                .when(
                    (F.col("event_type") == "PRESCRIPTION_STATUS")
                    & (F.col("current_status") == "OUT_OF_STOCK"),
                    "PRESCRIPTION_OUT_OF_STOCK"
                )

                .otherwise(F.lit(None).cast("string"))

            ).filter(
                F.col("alert_type").isNotNull()
            ).withColumn(
                "alert_id",
                F.concat_ws(
                    "-",
                    "event_id",
                    "alert_type"
                )
            )

            alert_count = alerts.count()

            if valid_count > 0:
                write_to_kafka(valid_df, PROCESSED_TOPIC)

            if invalid_count > 0:
                write_to_kafka(invalid_df, INVALID_TOPIC)

            if alert_count > 0:
                write_to_kafka(alerts, ALERT_TOPIC)

            print("\n" + "=" * 55)
            print(f"MICRO-BATCH: {batch_id}")
            print(f"Total events: {total_count}")
            print(f"Valid events: {valid_count}")
            print(f"Invalid events: {invalid_count}")
            print(f"Duplicates: {duplicate_count}")
            print(f"Business alerts: {alert_count}")
            print("=" * 55, flush=True)

        finally:

            valid_df.unpersist()

    finally:

        batch_df.unpersist()


# Start streaming query
query = (
    validated.writeStream
    .outputMode("append")
    .foreachBatch(process_batch)
    .option(
        "checkpointLocation",
        CHECKPOINT_PATH
    )
    .trigger(processingTime="10 seconds")
    .start()
)

print("Pharmaceutical streaming pipeline started", flush=True)

query.awaitTermination()
