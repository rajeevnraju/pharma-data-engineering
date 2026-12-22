import json
import random
from pathlib import Path
from datetime import date, timedelta

random.seed(42)

OUTPUT_DIR = Path(__file__).resolve().parents[1] / "data/master"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

locations = [
    ("Seattle", "WA", "West"),
    ("Boston", "MA", "Northeast"),
    ("New York", "NY", "Northeast"),
    ("Chicago", "IL", "Midwest"),
    ("Houston", "TX", "South"),
    ("Los Angeles", "CA", "West"),
    ("Miami", "FL", "South"),
    ("Denver", "CO", "West")
]

customer_types = [
    "HOSPITAL",
    "SPECIALTY_PHARMACY",
    "ONCOLOGY_CLINIC",
    "DISTRIBUTOR"
]

customers = []
patients = []
pharmacies = []
providers = []

# Generate customers
for i in range(1, 10001):

    city, state, region = random.choice(locations)
    customer_type = random.choice(customer_types)

    customers.append({
        "customer_id": f"CUST-{i:06d}",
        "customer_name": f"{customer_type}-{i:06d}",
        "customer_type": customer_type,
        "city": city,
        "state": state,
        "region": region,
        "country": "USA",
        "status": random.choices(
            ["ACTIVE", "INACTIVE"],
            weights=[95, 5]
        )[0],
        "created_date": str(
            date.today() - timedelta(
                days=random.randint(1, 1825)
            )
        )
    })

# Generate pharmacies
pharmacy_customers = [
    c for c in customers
    if c["customer_type"] == "SPECIALTY_PHARMACY"
    and c["status"] == "ACTIVE"
]

for i, customer in enumerate(
    random.sample(pharmacy_customers, 500), 1
):

    pharmacies.append({
        "pharmacy_id": f"PH-{i:05d}",
        "customer_id": customer["customer_id"],
        "pharmacy_name": f"Specialty Pharmacy {i}",
        "city": customer["city"],
        "state": customer["state"],
        "region": customer["region"],
        "status": "ACTIVE"
    })

# Generate healthcare providers
provider_customers = [
    c for c in customers
    if c["customer_type"] in [
        "HOSPITAL", "ONCOLOGY_CLINIC"
    ]
    and c["status"] == "ACTIVE"
]

for i in range(1, 2001):

    customer = random.choice(provider_customers)

    providers.append({
        "provider_id": f"HCP-{i:06d}",
        "provider_name": f"Provider {i:06d}",
        "customer_id": customer["customer_id"],
        "specialization": random.choice([
            "ONCOLOGY",
            "HEMATOLOGY",
            "INTERNAL_MEDICINE"
        ]),
        "city": customer["city"],
        "state": customer["state"],
        "status": "ACTIVE"
    })

# Generate synthetic patients
for i in range(1, 20001):

    pharmacy = random.choice(pharmacies)
    provider = random.choice(providers)

    patients.append({
        "patient_id": f"PAT-{i:06d}",
        "age_group": random.choice([
            "18-30",
            "31-45",
            "46-60",
            "61-75",
            "76+"
        ]),
        "city": pharmacy["city"],
        "state": pharmacy["state"],
        "region": pharmacy["region"],
        "pharmacy_id": pharmacy["pharmacy_id"],
        "provider_id": provider["provider_id"],
        "insurance_type": random.choice([
            "COMMERCIAL",
            "MEDICARE",
            "MEDICAID",
            "SELF_PAY"
        ]),
        "enrollment_date": str(
            date.today() - timedelta(
                days=random.randint(1, 1095)
            )
        ),
        "status": "ACTIVE"
    })

# Write JSON files
datasets = {
    "customers": customers,
    "patients": patients,
    "pharmacies": pharmacies,
    "healthcare_providers": providers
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
print("Output directory:", OUTPUT_DIR)
print("Master data generation completed successfully.")
