import json
from pathlib import Path

from common_watermark import connect_snowflake


REPORT_DIR = Path(
    "/app/pharma/validation/reports"
)


def write_audit_log(report):

    conn = connect_snowflake()

    try:

        with conn.cursor() as cursor:

            cursor.execute("""
                MERGE INTO
                    PHARMA_DB.AUDIT.RECONCILIATION_EXECUTION_LOG T

                USING
                (
                    SELECT PARSE_JSON(%s) AS R
                ) S

                ON T.EXECUTION_ID =
                    S.R:execution_id::VARCHAR

                WHEN NOT MATCHED THEN

                INSERT
                (
                    EXECUTION_ID,
                    PIPELINE_NAME,
                    START_TIMESTAMP,
                    END_TIMESTAMP,

                    POSTGRES_WATERMARK,
                    MONGODB_WATERMARK,
                    SNOWFLAKE_WATERMARK,
                    COMMON_WATERMARK,

                    POSTGRES_EVENT_COUNT,
                    MONGODB_EVENT_COUNT,
                    SNOWFLAKE_EVENT_COUNT,

                    TOTAL_CHECKS,
                    PASSED_CHECKS,
                    FAILED_CHECKS,

                    DATA_QUALITY_SCORE,
                    STATUS,
                    ERROR_MESSAGE,
                    REPORT_DATA
                )

                VALUES
                (
                    S.R:execution_id::VARCHAR,
                    S.R:pipeline_name::VARCHAR,

                    S.R:start_timestamp::TIMESTAMP_TZ,
                    S.R:end_timestamp::TIMESTAMP_TZ,

                    S.R:watermarks:postgresql::NUMBER,
                    S.R:watermarks:mongodb::NUMBER,
                    S.R:watermarks:snowflake::NUMBER,
                    S.R:watermarks:common::NUMBER,

                    S.R:event_counts:postgresql::NUMBER,
                    S.R:event_counts:mongodb::NUMBER,
                    S.R:event_counts:snowflake::NUMBER,

                    S.R:total_checks::NUMBER,
                    S.R:passed_checks::NUMBER,
                    S.R:failed_checks::NUMBER,

                    S.R:data_quality_score::NUMBER(5,2),

                    S.R:status::VARCHAR,
                    S.R:error_message::VARCHAR,

                    S.R
                )

            """, (json.dumps(report, default=str),))

            conn.commit()

            print(
                "Audit report persisted:",
                report["execution_id"]
            )

    finally:

        conn.close()


def main():

    reports = sorted(
        REPORT_DIR.glob("reconciliation_*.json"),
        key=lambda path: path.stat().st_mtime,
        reverse=True
    )

    if not reports:
        raise RuntimeError(
            "No reconciliation reports found"
        )

    latest_report = reports[0]

    print("Loading report:", latest_report.name)

    with latest_report.open() as file:
        report = json.load(file)

    write_audit_log(report)


if __name__ == "__main__":
    main()

