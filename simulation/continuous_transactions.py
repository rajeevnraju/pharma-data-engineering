import json
import os
import time
import random

from pathlib import Path
from datetime import datetime, timezone, timedelta
from decimal import Decimal, ROUND_HALF_UP
from collections import defaultdict

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

POSTGRES_URI = os.environ["POSTGRES_URI"]

INTERVAL = float(os.getenv("INTERVAL_SECONDS", "2"))
MAX_TRANSACTIONS = int(os.getenv("MAX_TRANSACTIONS", "100"))

DATA_DIR = (
    Path(__file__).resolve().parents[1]
    / "data/master"
)

def read_json(filename):
    with open(DATA_DIR / filename) as file:
        return json.load(file)

def money(value):
    return Decimal(str(value)).quantize(
        Decimal("0.01"),
        rounding=ROUND_HALF_UP
    )

medicines = read_json("medicines.json")
insurance_plans = read_json("insurance_plans.json")
copay_programs = read_json("copay_programs.json")

plans_by_type = defaultdict(list)

for plan in insurance_plans:
    plans_by_type[plan["insurance_type"]].append(plan)

programs_by_medicine = {
    p["medicine_id"]: p
    for p in copay_programs
}

def emit_event(cur, transaction_id, event_type, data):

    timestamp = datetime.now(timezone.utc)

    payload = {
        "transaction_id": transaction_id,
        "event_type": event_type,
        "event_timestamp": timestamp.isoformat(),
        "currency": "USD",
        **data
    }

    # Preserve exact financial values as decimal strings
    payload = json.loads(
        json.dumps(payload, default=str)
    )

    cur.execute("""
        INSERT INTO business_events (
            transaction_id,
            event_type,
            event_timestamp,
            event_data
        )
        VALUES (%s, %s, %s, %s)
    """, (
        transaction_id,
        event_type,
        timestamp,
        Jsonb(payload)
    ))


def generate_transaction(cur, patients):

    patient = random.choice(patients)
    medicine = random.choice(medicines)

    insurance_type = patient["insurance_type"]

    plan = random.choice(
        plans_by_type[insurance_type]
    )

    cur.execute("""
        SELECT nextval('live_transaction_seq') AS id
    """)

    number = cur.fetchone()["id"]

    transaction_id = f"LIVE-{number:08d}"
    prescription_id = f"RX-LIVE-{number:08d}"
    claim_id = f"CLM-LIVE-{number:08d}"

    quantity = random.randint(1, 3)

    unit_price = money(medicine["list_price"])
    total_amount = money(unit_price * quantity)

    common = {
        "patient_id": patient["patient_id"],
        "pharmacy_id": patient["pharmacy_id"],
        "provider_id": patient["provider_id"],
        "medicine_id": medicine["medicine_id"],
        "medicine_name": medicine["medicine_name"],
        "insurance_type": insurance_type,
        "prescription_id": prescription_id
    }

    # 1. Prescription created
    emit_event(
        cur,
        transaction_id,
        "PRESCRIPTION_STATUS",
        {
            **common,
            "previous_status": None,
            "current_status": "CREATED"
        }
    )

    # 2. Insurance claim
    approved = money(0)

    if insurance_type == "SELF_PAY":

        claim_status = "NOT_APPLICABLE"

    elif random.random() < 0.08:

        claim_status = "REJECTED"

    else:

        claim_status = "APPROVED"

        approved = money(
            total_amount *
            Decimal(plan["coverage_percentage"])
            / Decimal(100)
        )

    responsibility = total_amount - approved

    emit_event(
        cur,
        transaction_id,
        "INSURANCE_CLAIM",
        {
            **common,
            "claim_id": claim_id,
            "insurance_plan_id": plan["insurance_plan_id"],
            "claim_amount": total_amount,
            "approved_amount": approved,
            "patient_responsibility": responsibility,
            "claim_status": claim_status
        }
    )

    # Rejected prescriptions are not dispensed
    if claim_status == "REJECTED":

        emit_event(
            cur,
            transaction_id,
            "PRESCRIPTION_STATUS",
            {
                **common,
                "previous_status": "CREATED",
                "current_status": "ON_HOLD"
            }
        )

        return transaction_id, "ON_HOLD"

    # Check and initialize pharmacy inventory
    cur.execute("""
        INSERT INTO pharmacy_inventory (
            pharmacy_id,
            medicine_id,
            available_stock,
            reorder_level
        )
        VALUES (%s, %s, %s, %s)
        ON CONFLICT DO NOTHING
    """, (
        patient["pharmacy_id"],
        medicine["medicine_id"],
        random.randint(50, 200),
        medicine["reorder_level"]
    ))

    cur.execute("""
        SELECT available_stock, reorder_level
        FROM pharmacy_inventory
        WHERE pharmacy_id = %s
        AND medicine_id = %s
        FOR UPDATE
    """, (
        patient["pharmacy_id"],
        medicine["medicine_id"]
    ))

    inventory = cur.fetchone()

    if inventory["available_stock"] < quantity:

        emit_event(
            cur,
            transaction_id,
            "PRESCRIPTION_STATUS",
            {
                **common,
                "previous_status": "CREATED",
                "current_status": "OUT_OF_STOCK"
            }
        )

        return transaction_id, "OUT_OF_STOCK"

    # 3. Copay assistance
    assistance = money(0)
    program_id = None

    program = programs_by_medicine.get(
        medicine["medicine_id"]
    )

    if (
        program
        and claim_status == "APPROVED"
        and insurance_type in
            program["eligible_insurance_types"]
    ):

        year = datetime.now(timezone.utc).year
        pid = program["program_id"]

        cur.execute("""
            SELECT COALESCE(
                SUM(assistance_amount), 0
            ) AS used
            FROM copay_usage
            WHERE program_id = %s
            AND usage_year = %s
        """, (pid, year))

        budget_used = cur.fetchone()["used"]

        cur.execute("""
            SELECT COALESCE(
                SUM(assistance_amount), 0
            ) AS used
            FROM copay_usage
            WHERE program_id = %s
            AND patient_id = %s
            AND usage_year = %s
        """, (
            pid,
            patient["patient_id"],
            year
        ))

        patient_used = cur.fetchone()["used"]

        assistance = max(
            money(0),
            min(
                responsibility,
                money(
                    responsibility *
                    Decimal(program["assistance_percentage"])
                    / Decimal(100)
                ),
                money(program[
                    "maximum_assistance_per_transaction"
                ]),
                money(program["annual_patient_limit"])
                    - patient_used,
                money(program["annual_program_budget"])
                    - budget_used
            )
        )

        if assistance > 0:

            program_id = pid

            cur.execute("""
                INSERT INTO copay_usage (
                    program_id,
                    patient_id,
                    usage_year,
                    assistance_amount
                )
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (
                    program_id,
                    patient_id,
                    usage_year
                )
                DO UPDATE SET assistance_amount =
                    copay_usage.assistance_amount
                    + EXCLUDED.assistance_amount
            """, (
                pid,
                patient["patient_id"],
                year,
                assistance
            ))

    patient_paid = responsibility - assistance

    if assistance > 0:

        emit_event(
            cur,
            transaction_id,
            "COPAY_ASSISTANCE",
            {
                **common,
                "claim_id": claim_id,
                "program_id": program_id,
                "patient_responsibility": responsibility,
                "assistance_amount": assistance,
                "patient_paid": patient_paid,
                "status": "APPROVED"
            }
        )

    # 4. Medicine sale
    emit_event(
        cur,
        transaction_id,
        "MEDICINE_SALE",
        {
            **common,
            "claim_id": claim_id,
            "insurance_plan_id": plan["insurance_plan_id"],
            "copay_program_id": program_id,
            "quantity": quantity,
            "unit_price": unit_price,
            "total_amount": total_amount,
            "insurance_approved_amount": approved,
            "copay_assistance_amount": assistance,
            "patient_paid_amount": patient_paid,
            "status": "DISPENSED"
        }
    )

    # 5. Inventory update
    previous_stock = inventory["available_stock"]
    available_stock = previous_stock - quantity

    cur.execute("""
        UPDATE pharmacy_inventory
        SET available_stock = %s,
            last_updated_timestamp = CURRENT_TIMESTAMP
        WHERE pharmacy_id = %s
        AND medicine_id = %s
    """, (
        available_stock,
        patient["pharmacy_id"],
        medicine["medicine_id"]
    ))

    emit_event(
        cur,
        transaction_id,
        "INVENTORY_UPDATE",
        {
            **common,
            "previous_stock": previous_stock,
            "quantity_dispensed": quantity,
            "available_stock": available_stock,
            "reorder_level": inventory["reorder_level"],
            "inventory_status": (
                "LOW_STOCK"
                if available_stock <= inventory["reorder_level"]
                else "AVAILABLE"
            )
        }
    )

    emit_event(
        cur,
        transaction_id,
        "PRESCRIPTION_STATUS",
        {
            **common,
            "previous_status": "CREATED",
            "current_status": "FULFILLED"
        }
    )

    # Schedule reimbursement with compressed demo timing
    if approved > 0:

        due_at = (
            datetime.now(timezone.utc)
            + timedelta(seconds=random.randint(10, 60))
        )

        cur.execute("""
            INSERT INTO pending_reimbursements (
                transaction_id,
                claim_id,
                approved_amount,
                due_at
            )
            VALUES (%s, %s, %s, %s)
        """, (
            transaction_id,
            claim_id,
            approved,
            due_at
        ))

    return transaction_id, "DISPENSED"


def process_reimbursements(cur):

    cur.execute("""
        SELECT *
        FROM pending_reimbursements
        WHERE payment_status = 'PENDING'
        AND due_at <= CURRENT_TIMESTAMP
        FOR UPDATE
    """)

    payments = cur.fetchall()

    for payment in payments:

        approved = payment["approved_amount"]

        emit_event(
            cur,
            payment["transaction_id"],
            "INSURANCE_REIMBURSEMENT",
            {
                "payment_id": (
                    "PAY-" + payment["transaction_id"]
                ),
                "claim_id": payment["claim_id"],
                "approved_amount": approved,
                "paid_amount": approved,
                "outstanding_amount": money(0),
                "payment_status": "PAID"
            }
        )

        cur.execute("""
            UPDATE pending_reimbursements
            SET payment_status = 'PAID'
            WHERE transaction_id = %s
        """, (payment["transaction_id"],))

    return len(payments)


with psycopg.connect(
    POSTGRES_URI,
    row_factory=dict_row
) as conn:

    with conn.cursor() as cur:

        cur.execute("""
            SELECT patient_id,
                   pharmacy_id,
                   provider_id,
                   insurance_type
            FROM patients
            WHERE status = 'ACTIVE'
        """)

        patients = cur.fetchall()

        conn.commit()

        print("Patients loaded:", len(patients))
        print("Continuous simulator started")
        print("Interval:", INTERVAL, "seconds")

        count = 0

        try:

            while (
                MAX_TRANSACTIONS == 0
                or count < MAX_TRANSACTIONS
            ):

                with conn.transaction():

                    transaction_id, status = (
                        generate_transaction(cur, patients)
                    )

                    paid = process_reimbursements(cur)

                count += 1

                print(
                    f"{transaction_id} | "
                    f"{status} | "
                    f"Reimbursements processed: {paid}"
                )

                time.sleep(INTERVAL)

        except KeyboardInterrupt:

            print("Simulator stopped by user")

        print("Transactions generated:", count)

