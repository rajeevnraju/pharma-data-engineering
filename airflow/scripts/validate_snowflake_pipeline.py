import sys
import json

from snowflake_connection import get_connection


def query(cursor, sql):

    cursor.execute(sql)

    return cursor.fetchall()


def show_objects(cursor, sql):

    cursor.execute(sql)

    columns = [
        col[0].lower()
        for col in cursor.description
    ]

    return [
        dict(zip(columns, row))
        for row in cursor.fetchall()
    ]


def check_connection(cursor):

    rows = query(
        cursor,
        """
        SELECT
            CURRENT_ACCOUNT(),
            CURRENT_USER(),
            CURRENT_ROLE(),
            CURRENT_DATABASE(),
            CURRENT_WAREHOUSE(),
            CURRENT_TIMESTAMP()
        """
    )

    print("Snowflake session:", rows[0])

    print("SNOWFLAKE CONNECTION: PASS")


def check_snowpipe(cursor):

    pipes = [
        "PIPE_BUSINESS_EVENTS",
        "PIPE_BUSINESS_ALERTS",
        "PIPE_INVALID_EVENTS",
    ]

    failed = []

    for pipe in pipes:

        rows = query(
            cursor,
            f"""
            SELECT SYSTEM$PIPE_STATUS(
                'PHARMA_DB.RAW.{pipe}'
            )
            """
        )

        status = json.loads(rows[0][0])

        execution_state = status.get(
            "executionState",
            "UNKNOWN",
        )

        pending = status.get(
            "pendingFileCount",
            "UNKNOWN",
        )

        print(
            f"{pipe}: "
            f"state={execution_state}, "
            f"pending_files={pending}"
        )

        print(json.dumps(status, default=str))

        if execution_state != "RUNNING":
            failed.append(pipe)

    if failed:
        raise RuntimeError(
            f"Snowpipe validation failed: {failed}"
        )

    print("SNOWPIPE VALIDATION: PASS")


def check_data_layers(cursor):

    tables = [
        "RAW.RAW_BUSINESS_EVENTS",
        "RAW.RAW_BUSINESS_ALERTS",
        "RAW.RAW_INVALID_EVENTS",
        "STAGING.STG_BUSINESS_EVENTS",
        "CURATED.FACT_MEDICINE_SALES",
        "CURATED.FACT_INSURANCE_CLAIMS",
        "CURATED.FACT_COPAY_ASSISTANCE",
        "CURATED.FACT_REIMBURSEMENTS",
        "CURATED.FACT_INVENTORY",
        "CURATED.FACT_PRESCRIPTIONS",
    ]

    counts = {}

    for table in tables:

        rows = query(
            cursor,
            f"SELECT COUNT(*) FROM PHARMA_DB.{table}"
        )

        counts[table] = rows[0][0]

        print(f"{table}: {rows[0][0]}")

    duplicates = query(
        cursor,
        """
        SELECT COUNT(*)
        FROM (
            SELECT EVENT_ID
            FROM PHARMA_DB.STAGING.STG_BUSINESS_EVENTS
            GROUP BY EVENT_ID
            HAVING COUNT(*) > 1
        )
        """
    )[0][0]

    print("Duplicate staging event IDs:", duplicates)

    if duplicates:
        raise RuntimeError(
            "Duplicate staging event IDs detected"
        )

    raw_unique = query(
        cursor,
        """
        SELECT COUNT(
            DISTINCT EVENT_DATA: event_id::STRING
        )
        FROM PHARMA_DB.RAW.RAW_BUSINESS_EVENTS
        """
    )[0][0]

    staging_count = counts[
        "STAGING.STG_BUSINESS_EVENTS"
    ]

    print("RAW unique event IDs:", raw_unique)

    print("STAGING records:", staging_count)

    print(
        "RAW minus STAGING:",
        raw_unique - staging_count,
    )

    if staging_count == 0:
        raise RuntimeError(
            "STAGING business events is empty"
        )

    historical_sales = query(
        cursor,
        """
        SELECT COUNT(*)
        FROM PHARMA_DB.CURATED.FACT_MEDICINE_SALES
        WHERE SOURCE_SYSTEM = 'POSTGRESQL_HISTORICAL'
        """
    )[0][0]

    print("Historical curated sales:", historical_sales)

    if historical_sales != 50000:
        raise RuntimeError(
            "Unexpected historical sales count"
        )

    reporting_views = [
        "VW_BI_EXECUTIVE_KPI",
        "VW_BI_DAILY_SALES",
        "VW_BI_DEMAND_FORECAST",
    ]

    for view in reporting_views:

        rows = query(
            cursor,
            f"""
            SELECT COUNT(*)
            FROM PHARMA_DB.REPORTING.{view}
            """
        )

        print(f"{view}: {rows[0][0]}")

    print("DATA LAYER VALIDATION: PASS")


def check_streams_tasks(cursor):

    streams = show_objects(
        cursor,
        "SHOW STREAMS IN DATABASE PHARMA_DB"
    )

    tasks = show_objects(
        cursor,
        "SHOW TASKS IN DATABASE PHARMA_DB"
    )

    required_streams = {
        "STR_BUSINESS_EVENTS",
        "STR_CURATED_EVENTS",
    }

    required_tasks = {
        "TASK_LOAD_BUSINESS_EVENTS",
        "TASK_LOAD_CURATED_FACTS",
        "TASK_RUN_DATA_QUALITY",
    }

    failed = []

    print("===== STREAM STATUS =====")

    found_streams = set()

    for stream in streams:

        name = stream["name"]

        stale = str(
            stream.get("stale", "")
        ).lower()

        print(
            f"{stream['schema_name']}.{name}: "
            f"stale={stale}"
        )

        if name in required_streams:

            found_streams.add(name)

            if stale == "true":
                failed.append(f"Stale stream: {name}")

        elif stale == "true":

            print(
                f"WARNING: Noncritical stale stream: {name}"
            )

    for name in required_streams - found_streams:

        failed.append(f"Missing stream: {name}")

    print("===== TASK STATUS =====")

    found_tasks = set()

    for task in tasks:

        name = task["name"]

        state = str(
            task.get("state", "")
        ).lower()

        print(
            f"{task['schema_name']}.{name}: "
            f"state={state}"
        )

        if name in required_tasks:

            found_tasks.add(name)

            if state != "started":

                failed.append(
                    f"Task not started: {name}"
                )

    for name in required_tasks - found_tasks:

        failed.append(f"Missing task: {name}")

    print("===== RECENT TASK FAILURES =====")

    failures = query(
        cursor,
        """
        SELECT
            NAME,
            STATE,
            SCHEDULED_TIME,
            ERROR_MESSAGE
        FROM TABLE(
            PHARMA_DB.INFORMATION_SCHEMA.TASK_HISTORY(
                SCHEDULED_TIME_RANGE_START =>
                    DATEADD(
                        'hour',
                        -1,
                        CURRENT_TIMESTAMP()
                    ),
                RESULT_LIMIT => 1000
            )
        )
        WHERE DATABASE_NAME = 'PHARMA_DB'
          AND STATE IN ('FAILED', 'CANCELLED')
        ORDER BY SCHEDULED_TIME DESC
        """
    )

    for row in failures:

        print(row)

    print("Recent task failures:", len(failures))

    if failures:

        failed.append(
            "Recent Snowflake task failures detected"
        )

    if failed:

        raise RuntimeError(
            "; ".join(failed)
        )

    print("STREAMS AND TASKS VALIDATION: PASS")


checks = {
    "connection": check_connection,
    "snowpipe": check_snowpipe,
    "data_layers": check_data_layers,
    "streams_tasks": check_streams_tasks,
}


if __name__ == "__main__":

    if len(sys.argv) != 2 or sys.argv[1] not in checks:

        raise SystemExit(
            f"Usage: {sys.argv[0]} "
            f"{'|'.join(checks)}"
        )

    stage = sys.argv[1]

    print("=" * 70)

    print(f"SNOWFLAKE VALIDATION: {stage}")

    print("=" * 70)

    with get_connection() as conn:

        with conn.cursor() as cursor:

            checks[stage](cursor)

    print(f"VALIDATION COMPLETED: {stage}")

