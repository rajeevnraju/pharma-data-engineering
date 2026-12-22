import sys
import json

from snowflake_connection import get_connection


mode = sys.argv[1]

with get_connection() as conn:

    with conn.cursor() as cursor:

        cursor.execute("""
            SELECT EXECUTION_ID
            FROM PHARMA_DB.ANALYTICS.FORECAST_EXECUTION_LOG
        """)

        execution_ids = [
            row[0] for row in cursor.fetchall()
        ]

        if mode == "snapshot":

            print(json.dumps(execution_ids))

            sys.exit(0)

        if mode != "validate":

            raise RuntimeError("Invalid validation mode")

        previous_ids = set(json.loads(sys.argv[2]))

        new_ids = set(execution_ids) - previous_ids

        if len(new_ids) != 1:

            raise RuntimeError(
                f"Expected one new execution, found {len(new_ids)}"
            )

        execution_id = new_ids.pop()

        cursor.execute("""
            SELECT *
            FROM PHARMA_DB.ANALYTICS.FORECAST_EXECUTION_LOG
            WHERE EXECUTION_ID = %s
        """, (execution_id,))

        rows = cursor.fetchall()

        if len(rows) != 1:

            raise RuntimeError(
                "Expected one forecast audit record"
            )

        columns = [
            col[0].upper()
            for col in cursor.description
        ]

        audit = dict(zip(columns, rows[0]))

        if audit["STATUS"] != "SUCCESS":

            raise RuntimeError(
                "Forecast execution was not successful"
            )

        medicines = int(audit["ELIGIBLE_MEDICINES"])

        if medicines <= 0:

            raise RuntimeError("No eligible medicines")

        expected = {
            "FORECAST_RESULTS": medicines * 30 * 2,
            "FORECAST_BACKTEST_RESULTS": medicines * 30 * 2,
            "FORECAST_MODEL_EVALUATION": medicines * 2,
        }

        print("Execution ID:", execution_id)

        print("Eligible medicines:", medicines)

        for table, expected_count in expected.items():

            cursor.execute(f"""
                SELECT COUNT(*)
                FROM PHARMA_DB.ANALYTICS.{table}
                WHERE EXECUTION_ID = %s
            """, (execution_id,))

            actual_count = cursor.fetchone()[0]

            print(
                f"{table}: "
                f"actual={actual_count}, "
                f"expected={expected_count}"
            )

            if actual_count != expected_count:

                raise RuntimeError(
                    f"Record count mismatch: {table}"
                )

        cursor.execute("""
            SELECT COUNT(*)
            FROM PHARMA_DB.ANALYTICS.FORECAST_RESULTS
            WHERE EXECUTION_ID = %s
              AND IS_SELECTED_MODEL = TRUE
        """, (execution_id,))

        selected = cursor.fetchone()[0]

        if selected != medicines * 30:

            raise RuntimeError(
                "Selected forecast count mismatch"
            )

        cursor.execute("""
            SELECT COUNT(*)
            FROM PHARMA_DB.ANALYTICS.FORECAST_MODEL_EVALUATION
            WHERE EXECUTION_ID = %s
              AND IS_BEST_MODEL = TRUE
        """, (execution_id,))

        best_models = cursor.fetchone()[0]

        if best_models != medicines:

            raise RuntimeError(
                "Best model count mismatch"
            )

        print("Selected forecasts:", selected)

        print("Best models:", best_models)

        print("FORECAST EXECUTION VALIDATION: PASS")

