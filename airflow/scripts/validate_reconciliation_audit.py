import sys

from snowflake_connection import get_connection


if len(sys.argv) != 2:
    raise SystemExit(
        "Usage: validate_reconciliation_audit.py <execution_id>"
    )

execution_id = sys.argv[1]

sql = """
SELECT *
FROM PHARMA_DB.AUDIT.RECONCILIATION_EXECUTION_LOG
WHERE EXECUTION_ID = %s
"""

with get_connection() as conn:

    with conn.cursor() as cursor:

        cursor.execute(sql, (execution_id,))

        rows = cursor.fetchall()

        if len(rows) != 1:
            raise RuntimeError(
                f"Expected one audit record, found {len(rows)}"
            )

        columns = [
            col[0].upper()
            for col in cursor.description
        ]

        result = dict(zip(columns, rows[0]))


print("=" * 70)
print("RECONCILIATION AUDIT VALIDATION")
print("=" * 70)

for name, value in result.items():

    if name not in ("REPORT_DATA",):
        print(f"{name:35}: {value}")


required_columns = [
    "STATUS",
    "TOTAL_CHECKS",
    "PASSED_CHECKS",
    "FAILED_CHECKS",
    "DATA_QUALITY_SCORE",
]

missing = [
    name for name in required_columns
    if name not in result
]

if missing:
    raise RuntimeError(
        f"Missing required audit columns: {missing}"
    )


if (
    result["STATUS"] != "PASS"
    or result["TOTAL_CHECKS"] != 9
    or result["PASSED_CHECKS"] != 9
    or result["FAILED_CHECKS"] != 0
    or result["DATA_QUALITY_SCORE"] != 100
):
    raise RuntimeError(
        "Reconciliation audit validation failed"
    )


print("=" * 70)
print("RECONCILIATION AUDIT VALIDATION: PASS")
print("=" * 70)

