import os

from pymongo import MongoClient


mongo_uri = os.environ["MONGO_URI"]

expected_counts = {
    "customers": 10000,
    "patients": 20000,
    "pharmacies": 500,
    "healthcare_providers": 2000,
    "historical_sales": 50000,
    "medicines": 100,
    "insurance_plans": 200,
    "copay_programs": 50,
}

failed = []
total_expected = 0
total_actual = 0

with MongoClient(
    mongo_uri,
    serverSelectionTimeoutMS=10000
) as client:

    client.admin.command("ping")

    db = client["pharma_db"]

    print("=" * 75)
    print("PHARMACEUTICAL BATCH INGESTION VALIDATION")
    print("=" * 75)

    print(
        f"{'Collection':25}"
        f"{'Expected':>12}"
        f"{'Actual':>12}"
        f"{'Status':>12}"
    )

    for collection, expected in expected_counts.items():

        actual = db[collection].count_documents({})

        status = "PASS" if actual == expected else "FAIL"

        total_expected += expected
        total_actual += actual

        print(
            f"{collection:25}"
            f"{expected:>12}"
            f"{actual:>12}"
            f"{status:>12}"
        )

        if actual != expected:
            failed.append(collection)

    print("=" * 75)
    print(f"Expected total : {total_expected}")
    print(f"Actual total   : {total_actual}")
    print(f"Checks passed  : {len(expected_counts) - len(failed)}")
    print(f"Checks failed  : {len(failed)}")

    if failed:
        raise RuntimeError(
            f"Validation failed for collections: {failed}"
        )

    print("BATCH INGESTION VALIDATION: PASS")

