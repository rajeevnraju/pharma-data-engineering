import os
from collections import Counter

import psycopg
from pymongo import MongoClient
import snowflake.connector


POSTGRES_URI = os.environ["POSTGRES_URI"]
MONGO_URI = os.environ["MONGO_URI"]


# ==========================================
# SNOWFLAKE CONNECTION
# ==========================================

def connect_snowflake():

    return snowflake.connector.connect(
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


# ==========================================
# GET POSTGRESQL WATERMARK
# ==========================================

def postgres_watermark(conn):

    with conn.cursor() as cursor:

        cursor.execute("""
            SELECT COALESCE(MAX(event_id), 0)
            FROM business_events
        """)

        return int(cursor.fetchone()[0])


# ==========================================
# GET MONGODB WATERMARK
# ==========================================

def mongodb_watermark(db):

    document = db.business_events.find_one(
        {},
        {"_id": 0, "event_id": 1},
        sort=[("event_id", -1)]
    )

    return int(document["event_id"]) if document else 0


# ==========================================
# GET SNOWFLAKE WATERMARK
# ==========================================

def snowflake_watermark(conn):

    with conn.cursor() as cursor:

        cursor.execute("""
            SELECT COALESCE(MAX(EVENT_ID), 0)
            FROM PHARMA_DB.STAGING.STG_BUSINESS_EVENTS
        """)

        return int(cursor.fetchone()[0])


# ==========================================
# READ EVENTS UP TO COMMON WATERMARK
# ==========================================

def read_postgres(conn, watermark):

    with conn.cursor() as cursor:

        cursor.execute("""
            SELECT event_id, event_type
            FROM business_events
            WHERE event_id <= %s
        """, (watermark,))

        return cursor.fetchall()


def read_mongodb(db, watermark):

    documents = db.business_events.find(
        {"event_id": {"$lte": watermark}},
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


def read_snowflake(conn, watermark):

    with conn.cursor() as cursor:

        cursor.execute("""
            SELECT EVENT_ID, EVENT_TYPE
            FROM PHARMA_DB.STAGING.STG_BUSINESS_EVENTS
            WHERE EVENT_ID <= %s
        """, (watermark,))

        return cursor.fetchall()


# ==========================================
# RECONCILIATION
# ==========================================

def reconcile(source_name, source_rows,
              target_name, target_rows):

    source = dict(source_rows)
    target = dict(target_rows)

    missing = set(source) - set(target)
    unexpected = set(target) - set(source)

    source_duplicates = sum(
        count - 1
        for count in Counter(
            row[0] for row in source_rows
        ).values()
        if count > 1
    )

    target_duplicates = sum(
        count - 1
        for count in Counter(
            row[0] for row in target_rows
        ).values()
        if count > 1
    )

    type_mismatches = [
        event_id
        for event_id in set(source) & set(target)
        if source[event_id] != target[event_id]
    ]

    passed = not any([
        missing,
        unexpected,
        source_duplicates,
        target_duplicates,
        type_mismatches
    ])

    print("\n" + "=" * 60)
    print(f"{source_name} -> {target_name}")
    print("=" * 60)

    print("Source records       :", len(source_rows))
    print("Target records       :", len(target_rows))
    print("Missing events       :", len(missing))
    print("Unexpected events    :", len(unexpected))
    print("Source duplicates    :", source_duplicates)
    print("Target duplicates    :", target_duplicates)
    print("Event type mismatches:", len(type_mismatches))

    if missing:
        print("Missing IDs:", sorted(missing)[:20])

    if unexpected:
        print("Unexpected IDs:", sorted(unexpected)[:20])

    if type_mismatches:
        print("Type mismatch IDs:", type_mismatches[:20])

    print("STATUS:", "PASS" if passed else "MISMATCH")

    return passed


# ==========================================
# MAIN EXECUTION
# ==========================================

def main():

    print("Starting common-watermark reconciliation")

    with psycopg.connect(POSTGRES_URI) as pg_conn:

        with MongoClient(MONGO_URI) as mongo_client:

            mongo_db = mongo_client["pharma_db"]

            sf_conn = connect_snowflake()

            try:

                pg_max = postgres_watermark(pg_conn)
                mongo_max = mongodb_watermark(mongo_db)
                sf_max = snowflake_watermark(sf_conn)

                watermark = min(
                    pg_max,
                    mongo_max,
                    sf_max
                )

                print("\nWATERMARK SUMMARY")
                print("=" * 60)

                print("PostgreSQL maximum ID :", pg_max)
                print("MongoDB maximum ID    :", mongo_max)
                print("Snowflake maximum ID  :", sf_max)
                print("Common watermark      :", watermark)

                print("\nEVENT ID DISTANCE")
                print("MongoDB distance   :", pg_max - mongo_max)
                print("Snowflake distance :", pg_max - sf_max)

                if watermark <= 0:

                    print("STATUS: NO COMMON DATA")
                    return 2

                pg_rows = read_postgres(
                    pg_conn, watermark
                )

                mongo_rows = read_mongodb(
                    mongo_db, watermark
                )

                sf_rows = read_snowflake(
                    sf_conn, watermark
                )

                if not pg_rows:
                    print("STATUS: NO SOURCE DATA")
                    return 2

                results = [

                    reconcile(
                        "PostgreSQL", pg_rows,
                        "MongoDB", mongo_rows
                    ),

                    reconcile(
                        "PostgreSQL", pg_rows,
                        "Snowflake", sf_rows
                    ),

                    reconcile(
                        "MongoDB", mongo_rows,
                        "Snowflake", sf_rows
                    )
                ]

                print("\n" + "=" * 60)

                print("COMMON WATERMARK:", watermark)

                print(
                    "OVERALL STATUS:",
                    "PASS" if all(results) else "MISMATCH"
                )

                print("=" * 60)

                return 0 if all(results) else 1

            finally:

                sf_conn.close()


if __name__ == "__main__":
    raise SystemExit(main())

