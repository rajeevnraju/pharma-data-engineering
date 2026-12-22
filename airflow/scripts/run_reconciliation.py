import json
import subprocess
import sys

from pathlib import Path


root = Path("/app/pharma")

report_dir = root / "validation" / "reports"

report_dir.mkdir(
    parents=True,
    exist_ok=True,
)

before = set(
    report_dir.glob("reconciliation_*.json")
)

print("Starting reconciliation framework")

subprocess.run(
    [
        sys.executable,
        "-u",
        str(
            root / "validation"
            / "reconciliation_framework.py"
        ),
    ],
    cwd=str(root),
    check=True,
)

after = set(
    report_dir.glob("reconciliation_*.json")
)

new_reports = after - before

if len(new_reports) != 1:

    raise RuntimeError(
        f"Expected one new report, "
        f"found {len(new_reports)}"
    )

report_path = new_reports.pop()

with report_path.open() as file:

    report = json.load(file)

execution_id = report.get("execution_id")

if not execution_id:

    execution_id = report_path.stem.removeprefix(
        "reconciliation_"
    )

print(f"Generated report: {report_path.name}")

print("Reconciliation framework completed")

# DockerOperator captures the final output line as XCom.
print(execution_id)

