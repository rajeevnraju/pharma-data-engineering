import os
import json
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from flask import Flask, jsonify, request

app = Flask(__name__)

POSTGRES_URI = os.environ["POSTGRES_URI"]

BASE_DIR = Path(__file__).resolve().parent.parent
MASTER_DIR = BASE_DIR / "data" / "master"


def get_connection():
    return psycopg.connect(
        POSTGRES_URI,
        row_factory=dict_row
    )


# API health check
@app.get("/health")
def health():

    with get_connection() as conn:
        conn.execute("SELECT 1")

    return jsonify({
        "status": "healthy",
        "service": "pharma-rest-api",
        "database": "pharma_source"
    })


# Customer master data
@app.get("/api/customers")
def customers():

    limit = request.args.get("limit", 100, type=int)
    limit = max(1, min(limit, 1000))

    with get_connection() as conn:

        rows = conn.execute(
            """
            SELECT *
            FROM customers
            ORDER BY customer_id
            LIMIT %s
            """,
            (limit,)
        ).fetchall()

    return jsonify({
        "count": len(rows),
        "customers": rows
    })


# Medicine master data
@app.get("/api/medicines")
def medicines():

    with open(
        MASTER_DIR / "medicines.json",
        encoding="utf-8"
    ) as file:

        data = json.load(file)

    return jsonify({
        "count": len(data),
        "medicines": data
    })


# Common incremental event extraction
def read_events(event_type=None):

    try:
        after_id = int(request.args.get("after_id", 0))
        limit = int(request.args.get("limit", 100))

        if after_id < 0 or not 1 <= limit <= 1000:
            raise ValueError()

    except ValueError:

        return jsonify({
            "error": "Invalid after_id or limit"
        }), 400

    query = """
        SELECT
            event_id,
            event_timestamp,
            event_data
        FROM business_events
        WHERE event_id > %s
    """

    params = [after_id]

    if event_type:
        query += " AND event_type = %s"
        params.append(event_type)

    query += " ORDER BY event_id LIMIT %s"
    params.append(limit + 1)

    with get_connection() as conn:

        rows = conn.execute(
            query,
            params
        ).fetchall()

    has_more = len(rows) > limit
    rows = rows[:limit]

    events = []

    for row in rows:

        event = dict(row["event_data"])

        event["event_id"] = row["event_id"]

        event["event_timestamp"] = (
            row["event_timestamp"].isoformat()
        )

        events.append(event)

    next_after_id = (
        events[-1]["event_id"]
        if events else after_id
    )

    return jsonify({
        "count": len(events),
        "after_id": after_id,
        "next_after_id": next_after_id,
        "has_more": has_more,
        "events": events
    })


# All business events
@app.get("/api/events")
def all_events():
    return read_events()


# Medicine sales
@app.get("/api/transactions/sales")
def sales():
    return read_events("MEDICINE_SALE")


# Insurance claims
@app.get("/api/transactions/claims")
def claims():
    return read_events("INSURANCE_CLAIM")


# Copay assistance
@app.get("/api/transactions/copay")
def copay():
    return read_events("COPAY_ASSISTANCE")


# Insurance reimbursements
@app.get("/api/transactions/reimbursements")
def reimbursements():
    return read_events("INSURANCE_REIMBURSEMENT")


# Inventory movements
@app.get("/api/transactions/inventory")
def inventory():
    return read_events("INVENTORY_UPDATE")


# Prescription lifecycle
@app.get("/api/transactions/prescriptions")
def prescriptions():
    return read_events("PRESCRIPTION_STATUS")


@app.errorhandler(psycopg.Error)
def database_error(error):

    app.logger.error("Database operation failed")

    return jsonify({
        "status": "error",
        "message": "Database operation failed"
    }), 503


if __name__ == "__main__":

    app.run(
        host="0.0.0.0",
        port=5002,
        debug=False
    )
