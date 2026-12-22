import os
from collections import Counter

import psycopg
from pymongo import MongoClient
import snowflake.connector


# ==========================================
# DATABASE CONNECTIONS
# ==========================================

POSTGRES_URI = os.environ["POSTGRES_URI"]
MONGO_URI = os.environ["MONGO_URI"]


def read_postgres():

    with psycopg.connect(POSTGRES_URI) as conn:

        with conn.cursor() as cursor:

            cursor.execute("""
                SELECT event_id, event_type
                FROM business_events
            """)

            return cursor.fetchall()


def read_mongodb():

    with MongoClient(MONGO_URI) as client:

        db = client["pharma_db"]

        documents = db.business_events.find(
            {},
            {
                "_id": 0,
                "event_id": 1,
                "event_type": 1
            }
        )

        return [
            (int(doc["event_id"]), doc["event_type"])
            for doc in documents
        ]


def read_snowflake():

    conn = snowflake.connector.connect(
        account="YPEYVDG-IQ68228",
        user="RAJEEVNARICHAN@GMAIL.COM",
        authenticator="SNOWFLAKE_JWT",
        private_key_file=(
            "/app/pharma/snowflake/keys/rsa_key.p8"
        ),
        warehouse="COMPUTE_WH",
        database="PHARMA_DB",
        schema="STAGING",
        role="SYSADMIN"
    )

    try:

        with conn.cursor() as cursor:

            cursor.execute("""
                SELECT EVENT_ID, EVENT_TYPE
                FROM PHARMA_DB.STAGING.STG_BUSINESS_EVENTS
            """)

            return cursor.fetchall()

    finally:

        conn.close()


# ==========================================
# RECONCILIATION LOGIC
# ==========================================

def reconcile(source_name, source_rows,
              target_name, target_rows):

    source = dict(source_rows)
    target = dict(target_rows)

    source_ids = set(source)
    target_ids = set(target)

    missing = source_ids - target_ids
    unexpected = target_ids - source_ids

    source_counts = Counter(
        row[0] for row in source_rows
    )

    target_counts = Counter(
        row[0] for row in target_rows
    )

    source_duplicates = {
        event_id: count
        for event_id, count in source_counts.items()
        if count > 1
    }

    target_duplicates = {
        event_id: count
        for event_id, count in target_counts.items()
        if count > 1
    }

    type_mismatches = [
        event_id
        for event_id in source_ids & target_ids
        if source[event_id] != target[event_id]
    ]

    print("\n" + "=" * 60)
    print(f"{source_name} -> {target_name}")
    print("=" * 60)

    print(f"Source records       : {len(source_rows)}")
    print(f"Target records       : {len(target_rows)}")
    print(f"Source unique events : {len(source_ids)}")
    print(f"Target unique events : {len(target_ids)}")
    print(f"Missing events       : {len(missing)}")
    print(f"Unexpected events    : {len(unexpected)}")
    print(f"Source duplicate IDs : {len(source_duplicates)}")
    print(f"Target duplicate IDs : {len(target_duplicates)}")
    print(f"Event type mismatches: {len(type_mismatches)}")

    if missing:
        print("Missing IDs:", sorted(missing)[:20])

    if unexpected:
        print("Unexpected IDs:", sorted(unexpected)[:20])

    if source_duplicates:
        print("Source duplicates:", source_duplicates)

    if target_duplicates:
        print("Target duplicates:", target_duplicates)

    if type_mismatches:
        print("Type mismatch IDs:", type_mismatches[:20])

    passed = not any([
        missing,
        unexpected,
        source_duplicates,
        target_duplicates,
        type_mismatches
    ])

    print("STATUS:", "PASS" if passed else "MISMATCH")

    return passed


# ==========================================
# EVENT TYPE COUNTS
# ==========================================

def print_event_counts(pg, mongo, snowflake):

    pg_counts = Counter(row[1] for row in pg)
    mongo_counts = Counter(row[1] for row in mongo)
    sf_counts = Counter(row[1] for row in snowflake)

    event_types = sorted(
        set(pg_counts)
        | set(mongo_counts)
        | set(sf_counts)
    )

    print("\nEVENT TYPE RECONCILIATION")
    print("=" * 75)

    print(
        f"{'EVENT TYPE':30}"
        f"{'POSTGRES':>12}"
        f"{'MONGODB':>12}"
        f"{'SNOWFLAKE':>12}"
    )

    for event_type in event_types:

        print(
            f"{event_type:30}"
            f"{pg_counts[event_type]:>12}"
            f"{mongo_counts[event_type]:>12}"
            f"{sf_counts[event_type]:>12}"
        )


# ==========================================
# MAIN EXECUTION
# ==========================================

def main():

    print("Starting event-level reconciliation")

    postgres_rows = read_postgres()
    mongodb_rows = read_mongodb()
    snowflake_rows = read_snowflake()

    if not postgres_rows:
        raise RuntimeError(
            "PostgreSQL source contains no events"
        )

    results = [

        reconcile(
            "PostgreSQL", postgres_rows,
            "MongoDB", mongodb_rows
        ),

        reconcile(
            "PostgreSQL", postgres_rows,
            "Snowflake", snowflake_rows
        ),

        reconcile(
            "MongoDB", mongodb_rows,
            "Snowflake", snowflake_rows
        )
    ]

    print_event_counts(
        postgres_rows,
        mongodb_rows,
        snowflake_rows
    )

    print("\n" + "=" * 60)

    if all(results):
        print("OVERALL RECONCILIATION STATUS: PASS")
    else:
        print("OVERALL RECONCILIATION STATUS: MISMATCH")

    print("=" * 60)

    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())

