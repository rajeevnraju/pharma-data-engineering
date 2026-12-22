import json
import os
from pathlib import Path

import psycopg
from psycopg import sql

POSTGRES_URI = os.environ["POSTGRES_URI"]

DATA_DIR = (
    Path(__file__).resolve().parents[1]
    / "data/master"
)

datasets = [
    ("customers", "customer_id"),
    ("pharmacies", "pharmacy_id"),
    ("healthcare_providers", "provider_id"),
    ("patients", "patient_id")
]

def load_dataset(cursor, table_name, primary_key):

    file_path = DATA_DIR / f"{table_name}.json"

    with open(file_path) as file:
        records = json.load(file)

    if not records:
        raise ValueError(f"{table_name} is empty")

    columns = list(records[0].keys())

    update_columns = [
        col for col in columns
        if col != primary_key
    ]

    update_fields = [
        sql.SQL("{} = EXCLUDED.{}").format(
            sql.Identifier(col),
            sql.Identifier(col)
        )
        for col in update_columns
    ]

    update_fields.append(
        sql.SQL(
            "last_updated_timestamp = CURRENT_TIMESTAMP"
        )
    )

    query = sql.SQL("""
        INSERT INTO {} ({})
        VALUES ({})
        ON CONFLICT ({})
        DO UPDATE SET {}
    """).format(
        sql.Identifier(table_name),
        sql.SQL(", ").join(
            map(sql.Identifier, columns)
        ),
        sql.SQL(", ").join(
            sql.Placeholder() for _ in columns
        ),
        sql.Identifier(primary_key),
        sql.SQL(", ").join(update_fields)
    )

    values = [
        tuple(record[col] for col in columns)
        for record in records
    ]

    batch_size = 1000

    for start in range(0, len(values), batch_size):

        batch = values[start:start + batch_size]

        cursor.executemany(query, batch)

    print(f"{table_name}: {len(records)} records loaded")

    return len(records)


with psycopg.connect(POSTGRES_URI) as connection:

    with connection.cursor() as cursor:

        total = 0

        for table_name, primary_key in datasets:

            total += load_dataset(
                cursor,
                table_name,
                primary_key
            )

print("-" * 50)
print(f"Total records loaded: {total}")
print("PostgreSQL master data load completed.")

