import os
import json
from pathlib import Path
from datetime import date, datetime, timezone
from decimal import Decimal

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from pymongo import MongoClient, ReplaceOne
from bson.decimal128 import Decimal128


POSTGRES_URI = os.environ["POSTGRES_URI"]
MONGO_URI = os.environ["MONGO_URI"]

BATCH_SIZE = 1000

BASE_DIR = Path(__file__).resolve().parent.parent
MASTER_DIR = BASE_DIR / "data" / "master"

mongo_client = MongoClient(MONGO_URI)
mongo_db = mongo_client["pharma_db"]


POSTGRES_TABLES = {
    "customers": "customer_id",
    "pharmacies": "pharmacy_id",
    "healthcare_providers": "provider_id",
    "patients": "patient_id",
    "historical_sales": "transaction_id"
}


JSON_FILES = {
    "medicines": "medicine_id",
    "insurance_plans": "insurance_plan_id",
    "copay_programs": "program_id"
}


# Convert PostgreSQL data types to MongoDB types
def convert_value(value):

    if isinstance(value, Decimal):
        return Decimal128(value)

    if isinstance(value, datetime):
        return value

    if isinstance(value, date):
        return value.isoformat()

    if isinstance(value, dict):
        return {
            key: convert_value(val)
            for key, val in value.items()
        }

    if isinstance(value, list):
        return [convert_value(val) for val in value]

    return value


# Insert or update MongoDB documents
def write_batch(collection_name, records, key_field):

    collection = mongo_db[collection_name]

    operations = []

    for record in records:

        document = convert_value(dict(record))

        document["ingestion_timestamp"] = (
            datetime.now(timezone.utc)
        )

        operations.append(
            ReplaceOne(
                {key_field: document[key_field]},
                document,
                upsert=True
            )
        )

    if operations:

        collection.bulk_write(
            operations,
            ordered=False
        )

    return len(operations)


# Extract PostgreSQL data in batches
def load_postgres_table(table_name, key_field):

    print(f"\nLoading PostgreSQL table: {table_name}")

    collection = mongo_db[table_name]

    collection.create_index(
        key_field,
        unique=True
    )

    total = 0

    with psycopg.connect(
        POSTGRES_URI,
        row_factory=dict_row
    ) as conn:

        with conn.cursor(
            name=f"cursor_{table_name}"
        ) as cursor:

            query = sql.SQL(
                "SELECT * FROM {} ORDER BY {}"
            ).format(
                sql.Identifier(table_name),
                sql.Identifier(key_field)
            )

            cursor.execute(query)

            while True:

                records = cursor.fetchmany(BATCH_SIZE)

                if not records:
                    break

                total += write_batch(
                    table_name,
                    records,
                    key_field
                )

                print(f"Processed: {total}")

    print(f"Completed {table_name}: {total}")

    return total


# Extract JSON master data
def load_json_file(collection_name, key_field):

    print(f"\nLoading JSON: {collection_name}")

    file_path = MASTER_DIR / f"{collection_name}.json"

    with open(file_path, encoding="utf-8") as file:
        records = json.load(file)

    collection = mongo_db[collection_name]

    collection.create_index(
        key_field,
        unique=True
    )

    total = 0

    for start in range(0, len(records), BATCH_SIZE):

        batch = records[start:start + BATCH_SIZE]

        total += write_batch(
            collection_name,
            batch,
            key_field
        )

    print(f"Completed {collection_name}: {total}")

    return total


def create_indexes():

    mongo_db["patients"].create_index("pharmacy_id")
    mongo_db["patients"].create_index("insurance_type")

    mongo_db["historical_sales"].create_index("medicine_id")
    mongo_db["historical_sales"].create_index("patient_id")
    mongo_db["historical_sales"].create_index("transaction_date")
    mongo_db["historical_sales"].create_index("insurance_type")
    mongo_db["historical_sales"].create_index("claim_status")
    mongo_db["historical_sales"].create_index("reimbursement_status")

    print("\nAdditional indexes created")


def main():

    mongo_client.admin.command("ping")

    print("MongoDB connection successful")
    print("Starting pharmaceutical batch ingestion")

    total = 0

    for table, key in POSTGRES_TABLES.items():
        total += load_postgres_table(table, key)

    for collection, key in JSON_FILES.items():
        total += load_json_file(collection, key)

    create_indexes()

    print("\n" + "=" * 50)
    print("MONGODB INGESTION SUMMARY")
    print("=" * 50)

    for collection in list(POSTGRES_TABLES) + list(JSON_FILES):

        count = mongo_db[collection].count_documents({})

        print(f"{collection:25} {count:>10,}")

    print("=" * 50)
    print(f"Total records processed: {total:,}")

    mongo_client.close()


if __name__ == "__main__":
    main()
