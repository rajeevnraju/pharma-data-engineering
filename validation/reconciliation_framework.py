import json
import uuid
from pathlib import Path
from datetime import datetime, timezone

import psycopg
from pymongo import MongoClient

import common_watermark as wm
import financial_reconciliation as fin


REPORT_DIR = Path(
    "/app/pharma/validation/reports"
)


# ==========================================
# POSTGRESQL FINANCIAL DATA
# ==========================================

def read_pg_sales(conn, watermark):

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
              AND event_id <= %s

        """, (watermark,))

        return cursor.fetchall()


# ==========================================
# MONGODB FINANCIAL DATA
# ==========================================

def read_mongo_sales(db, watermark):

    projection = {
        "_id": 0,
        "transaction_id": 1
    }

    projection.update({
        field: 1 for field in fin.FIELDS
    })

    documents = db.business_events.find(
        {
            "event_type": "MEDICINE_SALE",
            "event_id": {"$lte": watermark}
        },
        projection
    )

    return [
        (
            doc["transaction_id"],
            *[doc.get(field) for field in fin.FIELDS]
        )
        for doc in documents
    ]


# ==========================================
# SNOWFLAKE FINANCIAL DATA
# ==========================================

def read_sf_sales(conn, watermark):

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
              AND EVENT_ID <= %s

        """, (watermark,))

        return cursor.fetchall()


# ==========================================
# MAIN RECONCILIATION
# ==========================================

def run_reconciliation(report):

    with psycopg.connect(wm.POSTGRES_URI) as pg:

        with MongoClient(wm.MONGO_URI) as mongo:

            db = mongo["pharma_db"]
            sf = wm.connect_snowflake()

            try:

                # Determine common watermark

                pg_max = wm.postgres_watermark(pg)
                mongo_max = wm.mongodb_watermark(db)
                sf_max = wm.snowflake_watermark(sf)

                watermark = min(
                    pg_max,
                    mongo_max,
                    sf_max
                )

                report["watermarks"] = {
                    "postgresql": pg_max,
                    "mongodb": mongo_max,
                    "snowflake": sf_max,
                    "common": watermark
                }

                print("\nWATERMARK SUMMARY")

                print(json.dumps(
                    report["watermarks"],
                    indent=4
                ))

                if watermark <= 0:
                    raise RuntimeError(
                        "No common event data available"
                    )

                # Read event data

                pg_events = wm.read_postgres(
                    pg, watermark
                )

                mongo_events = wm.read_mongodb(
                    db, watermark
                )

                sf_events = wm.read_snowflake(
                    sf, watermark
                )

                if not pg_events:
                    raise RuntimeError(
                        "No source events available"
                    )

                report["event_counts"] = {
                    "postgresql": len(pg_events),
                    "mongodb": len(mongo_events),
                    "snowflake": len(sf_events)
                }

                # Event reconciliation

                event_results = {

                    "postgres_to_mongo":
                        wm.reconcile(
                            "PostgreSQL", pg_events,
                            "MongoDB", mongo_events
                        ),

                    "postgres_to_snowflake":
                        wm.reconcile(
                            "PostgreSQL", pg_events,
                            "Snowflake", sf_events
                        ),

                    "mongo_to_snowflake":
                        wm.reconcile(
                            "MongoDB", mongo_events,
                            "Snowflake", sf_events
                        )
                }

                report["event_checks"] = event_results

                # Read financial data

                pg_sales = fin.prepare_records(
                    read_pg_sales(pg, watermark)
                )

                mongo_sales = fin.prepare_records(
                    read_mongo_sales(db, watermark)
                )

                sf_sales = fin.prepare_records(
                    read_sf_sales(sf, watermark)
                )

                if not pg_sales:
                    raise RuntimeError(
                        "No source sales available"
                    )

                # Financial reconciliation

                financial_results = {

                    "postgres_to_mongo":
                        fin.reconcile(
                            "PostgreSQL", pg_sales,
                            "MongoDB", mongo_sales
                        ),

                    "postgres_to_snowflake":
                        fin.reconcile(
                            "PostgreSQL", pg_sales,
                            "Snowflake", sf_sales
                        ),

                    "mongo_to_snowflake":
                        fin.reconcile(
                            "MongoDB", mongo_sales,
                            "Snowflake", sf_sales
                        ),

                    "postgres_financial_rules":
                        fin.validate_financial_rules(
                            "PostgreSQL", pg_sales
                        ),

                    "mongo_financial_rules":
                        fin.validate_financial_rules(
                            "MongoDB", mongo_sales
                        ),

                    "snowflake_financial_rules":
                        fin.validate_financial_rules(
                            "Snowflake", sf_sales
                        )
                }

                report["financial_checks"] = (
                    financial_results
                )

                # Financial totals

                report["financial_totals"] = {

                    "postgresql":
                        fin.calculate_totals(pg_sales),

                    "mongodb":
                        fin.calculate_totals(mongo_sales),

                    "snowflake":
                        fin.calculate_totals(sf_sales)
                }

                # Consolidated status

                results = (
                    list(event_results.values())
                    + list(financial_results.values())
                )

                report["total_checks"] = len(results)

                report["passed_checks"] = sum(results)

                report["failed_checks"] = (
                    len(results) - sum(results)
                )

                report["data_quality_score"] = round(
                    100 * sum(results) / len(results),
                    2
                )

                report["status"] = (
                    "PASS" if all(results)
                    else "MISMATCH"
                )

            finally:

                sf.close()


# ==========================================
# EXECUTION AND REPORT GENERATION
# ==========================================

def main():

    execution_id = str(uuid.uuid4())

    report = {
        "execution_id": execution_id,
        "pipeline_name": "PHARMA_RECONCILIATION",
        "start_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }

    try:

        run_reconciliation(report)

    except Exception as exc:

        report["status"] = "ERROR"
        report["error_message"] = str(exc)

    finally:

        report["end_timestamp"] = datetime.now(
            timezone.utc
        ).isoformat()

        REPORT_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        report_file = REPORT_DIR / (
            f"reconciliation_{execution_id}.json"
        )

        with report_file.open("w") as file:

            json.dump(
                report,
                file,
                indent=4,
                default=str
            )

        print("\n" + "=" * 70)
        print("CONSOLIDATED RECONCILIATION REPORT")
        print("=" * 70)

        print(json.dumps(
            report,
            indent=4,
            default=str
        ))

        print("\nReport saved:", report_file)

        from audit_logger import write_audit_log

        write_audit_log(report)


    return {
        "PASS": 0,
        "MISMATCH": 1,
        "ERROR": 2
    }.get(report["status"], 2)


if __name__ == "__main__":
    raise SystemExit(main())

