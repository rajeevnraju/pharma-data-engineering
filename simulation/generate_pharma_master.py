import json
import random
from pathlib import Path

random.seed(43)

OUTPUT_DIR = Path(__file__).resolve().parents[1] / "data/master"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

medicines = []
insurance_plans = []
copay_programs = []

# Medicine categories
categories = [
    "ONCOLOGY",
    "HEMATOLOGY",
    "IMMUNOLOGY",
    "SPECIALTY_THERAPEUTICS"
]

medicine_names = [
    "ADCETRIS",
    "PADCEV",
    "TUKYSA",
    "TIVDAK"
]

# Generate 100 medicines
for i in range(1, 101):

    medicine_name = (
        medicine_names[i - 1]
        if i <= len(medicine_names)
        else f"SIM-MEDICINE-{i:03d}"
    )

    list_price = random.randint(1000, 25000)

    medicines.append({
        "medicine_id": f"MED-{i:05d}",
        "medicine_name": medicine_name,
        "therapeutic_category": (
            "ONCOLOGY" if i <= 4
            else random.choice(categories)
        ),
        "dosage_form": random.choice([
            "TABLET",
            "CAPSULE",
            "INJECTION"
        ]) if i > 4 else (
            "TABLET" if medicine_name == "TUKYSA"
            else "INJECTION"
        ),
        "list_price": list_price,
        "currency": "USD",
        "reorder_level": random.randint(10, 50),
        "lead_time_days": random.randint(3, 30),
        "status": "ACTIVE"
    })

# Generate 200 insurance plans
insurance_types = [
    "COMMERCIAL",
    "MEDICARE",
    "MEDICAID",
    "SELF_PAY"
]

for i in range(1, 201):

    insurance_type = insurance_types[(i - 1) % 4]

    coverage = (
        0 if insurance_type == "SELF_PAY"
        else random.randint(60, 95)
    )

    insurance_plans.append({
        "insurance_plan_id": f"INS-{i:05d}",
        "insurance_provider": (
            "SELF_PAY" if insurance_type == "SELF_PAY"
            else f"SIM-INSURER-{(i - 1) % 20 + 1:03d}"
        ),
        "plan_name": f"Insurance Plan {i:03d}",
        "insurance_type": insurance_type,
        "coverage_percentage": coverage,
        "settlement_days": (
            0 if insurance_type == "SELF_PAY"
            else random.randint(5, 30)
        ),
        "currency": "USD",
        "status": "ACTIVE"
    })

# Generate 50 copay assistance programs
selected_medicines = random.sample(medicines, 50)

for i, medicine in enumerate(selected_medicines, 1):

    copay_programs.append({
        "program_id": f"PRG-{i:05d}",
        "program_name": f"Copay Assistance Program {i}",
        "medicine_id": medicine["medicine_id"],
        "eligible_insurance_types": ["COMMERCIAL"],
        "assistance_percentage": random.randint(70, 100),
        "maximum_assistance_per_transaction":
            random.randint(500, 5000),
        "annual_patient_limit":
            random.randint(5000, 25000),
        "annual_program_budget":
            random.randint(1000000, 10000000),
        "currency": "USD",
        "status": "ACTIVE"
    })

# Save JSON files
datasets = {
    "medicines": medicines,
    "insurance_plans": insurance_plans,
    "copay_programs": copay_programs
}

for name, records in datasets.items():

    file_path = OUTPUT_DIR / f"{name}.json"

    with open(file_path, "w") as file:
        json.dump(records, file, indent=2)

    print(f"{name}: {len(records)} records generated")

print("-" * 50)
print("Total records:", sum(
    len(records) for records in datasets.values()
))
print("Pharmaceutical master data generation completed.")
