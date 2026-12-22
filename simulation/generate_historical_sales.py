import json
import os
import random
from pathlib import Path
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from collections import defaultdict

import psycopg
from psycopg.rows import dict_row

random.seed(44)

POSTGRES_URI = os.environ["POSTGRES_URI"]

DATA_DIR = (
    Path(__file__).resolve().parents[1]
    / "data/master"
)

TOTAL_TRANSACTIONS = 50000
TODAY = date.today()

def money(value):
    return Decimal(str(value)).quantize(
        Decimal("0.01"),
        rounding=ROUND_HALF_UP
    )

def read_json(filename):
    with open(DATA_DIR / filename) as file:
        return json.load(file)

medicines = read_json("medicines.json")
insurance_plans = read_json("insurance_plans.json")
copay_programs = read_json("copay_programs.json")

plans_by_type = defaultdict(list)

for plan in insurance_plans:
    plans_by_type[plan["insurance_type"]].append(plan)

programs_by_medicine = {
    program["medicine_id"]: program
    for program in copay_programs
}

patient_usage = defaultdict(Decimal)
program_usage = defaultdict(Decimal)

with psycopg.connect(
    POSTGRES_URI,
    row_factory=dict_row
) as conn:

    with conn.cursor() as cur:

        cur.execute("""
            SELECT patient_id,
                   pharmacy_id,
                   provider_id,
                   insurance_type,
                   enrollment_date
            FROM patients
            WHERE status = 'ACTIVE'
            ORDER BY patient_id
        """)

        patients = cur.fetchall()

        print(f"Patients loaded: {len(patients)}")

        records = []

        for i in range(1, TOTAL_TRANSACTIONS + 1):

            patient = random.choice(patients)
            medicine = random.choice(medicines)

            insurance_type = patient["insurance_type"]

            plan = random.choice(
                plans_by_type[insurance_type]
            )

            earliest_date = max(
                TODAY - timedelta(days=365),
                patient["enrollment_date"]
            )

            transaction_date = (
                earliest_date + timedelta(
                    days=random.randint(
                        0,
                        (TODAY - earliest_date).days
                    )
                )
            )

            quantity = random.randint(1, 3)

            unit_price = money(medicine["list_price"])
            total_amount = money(quantity * unit_price)

            approved = money(0)
            assistance = money(0)
            reimbursement = money(0)
            program_id = None

            # Insurance claim processing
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

            # Copay assistance
            program = programs_by_medicine.get(
                medicine["medicine_id"]
            )

            if (
                program
                and claim_status == "APPROVED"
                and insurance_type in
                    program["eligible_insurance_types"]
            ):

                year = transaction_date.year

                patient_key = (
                    patient["patient_id"],
                    program["program_id"],
                    year
                )

                program_key = (
                    program["program_id"],
                    year
                )

                patient_remaining = max(
                    money(0),
                    money(program["annual_patient_limit"])
                    - patient_usage[patient_key]
                )

                budget_remaining = max(
                    money(0),
                    money(program["annual_program_budget"])
                    - program_usage[program_key]
                )

                assistance = min(
                    money(
                        responsibility *
                        Decimal(
                            program["assistance_percentage"]
                        ) / Decimal(100)
                    ),
                    money(
                        program[
                            "maximum_assistance_per_transaction"
                        ]
                    ),
                    responsibility,
                    patient_remaining,
                    budget_remaining
                )

                if assistance > 0:

                    program_id = program["program_id"]

                    patient_usage[patient_key] += assistance
                    program_usage[program_key] += assistance

            patient_paid = responsibility - assistance

            # Insurance reimbursement
            if approved == 0:

                reimbursement_status = "NOT_APPLICABLE"

            else:

                age_days = (
                    TODAY - transaction_date
                ).days

                if age_days >= plan["settlement_days"]:

                    reimbursement = random.choices(
                        [
                            approved,
                            money(approved * Decimal("0.5")),
                            money(0)
                        ],
                        weights=[90, 7, 3]
                    )[0]

                if reimbursement == approved:
                    reimbursement_status = "PAID"

                elif reimbursement > 0:
                    reimbursement_status = "PARTIAL"

                elif age_days > plan["settlement_days"]:
                    reimbursement_status = "OVERDUE"

                else:
                    reimbursement_status = "PENDING"

            outstanding = approved - reimbursement

            records.append((
                f"TXN-{i:08d}",
                patient["patient_id"],
                patient["pharmacy_id"],
                patient["provider_id"],
                medicine["medicine_id"],
                medicine["medicine_name"],
                plan["insurance_plan_id"],
                insurance_type,
                program_id,
                quantity,
                unit_price,
                total_amount,
                approved,
                responsibility,
                assistance,
                patient_paid,
                reimbursement,
                outstanding,
                claim_status,
                reimbursement_status,
                "USD",
                transaction_date
            ))

        query = """
            INSERT INTO historical_sales (
                transaction_id,
                patient_id,
                pharmacy_id,
                provider_id,
                medicine_id,
                medicine_name,
                insurance_plan_id,
                insurance_type,
                copay_program_id,
                quantity,
                unit_price,
                total_amount,
                insurance_approved_amount,
                patient_responsibility,
                copay_assistance_amount,
                patient_paid_amount,
                reimbursement_paid_amount,
                outstanding_amount,
                claim_status,
                reimbursement_status,
                currency,
                transaction_date
            )
            VALUES (
                %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
                %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s
            )
            ON CONFLICT (transaction_id) DO NOTHING
        """

        batch_size = 1000

        for start in range(
            0, len(records), batch_size
        ):

            batch = records[start:start + batch_size]

            cur.executemany(query, batch)

            if (start + len(batch)) % 10000 == 0:
                print(
                    f"Processed: {start + len(batch)}"
                )

        cur.execute(
            "SELECT COUNT(*) AS count FROM historical_sales"
        )

        count = cur.fetchone()["count"]

print("-" * 50)
print(f"Historical transactions in database: {count}")
print("Historical transaction generation completed.")

