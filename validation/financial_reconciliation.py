import os
from decimal import Decimal, ROUND_HALF_UP

import psycopg
from pymongo import MongoClient
from bson.decimal128 import Decimal128
import snowflake.connector


POSTGRES_URI = os.environ["POSTGRES_URI"]
MONGO_URI = os.environ["MONGO_URI"]

MONEY_FIELDS = [
    "total_amount",
    "insurance_approved_amount",
    "copay_assistance_amount",
    "patient_paid_amount"
]

FIELDS = ["quantity"] + MONEY_FIELDS


# ==========================================
# FINANCIAL DATA TYPE CONVERSION
# ==========================================

def normalize(value, field):

    if value is None:
        raise ValueError(f"Missing financial field: {field}")

    if isinstance(value, Decimal128):
        value = value.to_decimal()

    value = Decimal(str(value))

    if not value.is_finite():
        raise ValueError(f"Invalid numeric value: {field}")

    if field == "quantity":
        if value != value.to_integral_value():
            raise ValueError("Non-integer quantity")
        return int(value)

    return value.quantize(
        Decimal("0.01"),
        rounding=ROUND_HALF_UP
    )


# ==========================================
# POSTGRESQL SOURCE
# ==========================================

def read_postgres():

    with psycopg.connect(POSTGRES_URI) as conn:

        with conn.cursor() as cursor:

            cursor.execute("""
                SELECT
                    transaction_id,
                    event_data->>'quantity',
                    event_data->>'total_amount',
                    event_data->>'insurance_approved_amount',
                    event_data->>'copay_assistance_amount',
                    event_data->>'patient_paid_amount'
                FROM business_events
                WHERE event_type = 'MEDICINE_SALE'
            """)

            return cursor.fetchall()


# ==========================================
# MONGODB TARGET
# ==========================================

def read_mongodb():

    with MongoClient(MONGO_URI) as client:

        db = client["pharma_db"]

        projection = {
            "_id": 0,
            "transaction_id": 1
        }

        projection.update({
            field: 1 for field in FIELDS
        })

        documents = db.business_events.find(
            {"event_type": "MEDICINE_SALE"},
            projection
        )

        return [
            (
                doc["transaction_id"],
                *[doc.get(field) for field in FIELDS]
            )
            for doc in documents
        ]


# ==========================================
# SNOWFLAKE TARGET
# ==========================================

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
        schema="CURATED",
        role="SYSADMIN"
    )

    try:

        with conn.cursor() as cursor:

            cursor.execute("""
                SELECT
                    TRANSACTION_ID,
                    QUANTITY,
                    TOTAL_AMOUNT,
                    INSURANCE_APPROVED_AMOUNT,
                    COPAY_ASSISTANCE_AMOUNT,
                    PATIENT_PAID_AMOUNT
                FROM PHARMA_DB.CURATED.FACT_MEDICINE_SALES
                WHERE SOURCE_SYSTEM = 'KAFKA_STREAMING'
            """)

            return cursor.fetchall()

    finally:

        conn.close()


# ==========================================
# NORMALIZE TRANSACTION RECORDS
# ==========================================

def prepare_records(rows):

    records = {}

    for row in rows:

        transaction_id = row[0]

        if transaction_id in records:
            raise ValueError(
                f"Duplicate transaction: {transaction_id}"
            )

        records[transaction_id] = {
            field: normalize(value, field)
            for field, value in zip(FIELDS, row[1:])
        }

    return records


# ==========================================
# AGGREGATE FINANCIAL TOTALS
# ==========================================

def calculate_totals(records):

    totals = {
        "transactions": len(records),
        "quantity": 0
    }

    for field in MONEY_FIELDS:
        totals[field] = Decimal("0.00")

    for record in records.values():

        for field in FIELDS:
            totals[field] += record[field]

    return totals


# ==========================================
# TRANSACTION LEVEL RECONCILIATION
# ==========================================

def reconcile(source_name, source,
              target_name, target):

    missing = set(source) - set(target)
    unexpected = set(target) - set(source)

    mismatches = []

    for transaction_id in sorted(
        set(source) & set(target)
    ):

        for field in FIELDS:

            source_value = source[transaction_id][field]
            target_value = target[transaction_id][field]

            if source_value != target_value:

                mismatches.append({
                    "transaction_id": transaction_id,
                    "field": field,
                    "source": source_value,
                    "target": target_value,
                    "difference": (
                        source_value - target_value
                    )
                })

    print("\n" + "=" * 70)
    print(f"{source_name} -> {target_name}")
    print("=" * 70)

    print("Missing transactions   :", len(missing))
    print("Unexpected transactions:", len(unexpected))
    print("Financial field errors :", len(mismatches))

    if missing:
        print("Missing IDs:", sorted(missing)[:20])

    if unexpected:
        print("Unexpected IDs:", sorted(unexpected)[:20])

    for mismatch in mismatches[:20]:
        print(mismatch)

    passed = not any([
        missing,
        unexpected,
        mismatches
    ])

    print("STATUS:", "PASS" if passed else "MISMATCH")

    return passed


# ==========================================
# BUSINESS RULE VALIDATION
# ==========================================

def validate_financial_rules(name, records):

    invalid = []

    for transaction_id, record in records.items():

        allocated = (
            record["insurance_approved_amount"]
            + record["copay_assistance_amount"]
            + record["patient_paid_amount"]
        )

        if record["total_amount"] != allocated:
            invalid.append(transaction_id)

    print(f"\n{name} financial rule validation")
    print("Invalid transactions:", len(invalid))

    if invalid:
        print("Invalid IDs:", invalid[:20])

    return len(invalid) == 0


# ==========================================
# MAIN EXECUTION
# ==========================================

def main():

    print("Starting financial reconciliation")

    postgres = prepare_records(read_postgres())
    mongodb = prepare_records(read_mongodb())
    snowflake = prepare_records(read_snowflake())

    if not postgres:
        raise RuntimeError(
            "No medicine sales found in PostgreSQL"
        )

    pg_totals = calculate_totals(postgres)
    mongo_totals = calculate_totals(mongodb)
    sf_totals = calculate_totals(snowflake)

    print("\nFINANCIAL TOTALS")
    print("=" * 100)

    print(
        f"{'METRIC':30}"
        f"{'POSTGRESQL':>20}"
        f"{'MONGODB':>20}"
        f"{'SNOWFLAKE':>20}"
    )

    for field in pg_totals:

        print(
            f"{field:30}"
            f"{pg_totals[field]:>20,}"
            f"{mongo_totals[field]:>20,}"
            f"{sf_totals[field]:>20,}"
        )

    results = [

        reconcile(
            "PostgreSQL", postgres,
            "MongoDB", mongodb
        ),

        reconcile(
            "PostgreSQL", postgres,
            "Snowflake", snowflake
        ),

        reconcile(
            "MongoDB", mongodb,
            "Snowflake", snowflake
        ),

        validate_financial_rules(
            "PostgreSQL", postgres
        ),

        validate_financial_rules(
            "MongoDB", mongodb
        ),

        validate_financial_rules(
            "Snowflake", snowflake
        )
    ]

    print("\n" + "=" * 70)

    print(
        "OVERALL FINANCIAL RECONCILIATION:",
        "PASS" if all(results) else "FAIL"
    )

    print("=" * 70)

    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())

