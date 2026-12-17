
import os
import sys
import csv
import subprocess
import time
from pathlib import Path
from datetime import datetime

# Project directories
TEST_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TEST_DIR.parents[1]
MONITORING_DIR = PROJECT_ROOT / "monitoring"

# Persistent report location
REPORT_FILE = MONITORING_DIR / "data_quality_test_report.csv"

# Configure PySpark to use the current virtual environment
env = os.environ.copy()
env["PYSPARK_PYTHON"] = sys.executable
env["PYSPARK_DRIVER_PYTHON"] = sys.executable

# All individual data quality tests
test_scripts = [
    "test_customer_data_quality.py",
    "test_subscription_referential_integrity.py",
    "test_subscription_primary_key.py",
    "test_billing_primary_key.py",
    "test_usage_primary_key.py",
    "test_support_primary_key.py"
]

results = []

# One timestamp shared by all tests in this run
run_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

print("=" * 65)
print("       TELECOM CUSTOMER 360 - DATA QUALITY TEST RUNNER")
print("=" * 65)
print(f"Execution started: {run_timestamp}")
print()

for script in test_scripts:

    script_path = TEST_DIR / script

    print("\n" + "=" * 65)
    print(f"RUNNING: {script}")
    print("=" * 65)

    if not script_path.exists():
        print(f"ERROR: Test file not found: {script}")
        results.append((script, "NOT FOUND", 0, ""))
        continue

    start_time = time.time()

    try:
        process = subprocess.run(
            [sys.executable, str(script_path)],
            cwd=PROJECT_ROOT,
            env=env,
            check=False
        )

        duration = round(time.time() - start_time, 2)
        return_code = process.returncode

        if return_code == 0:
            status = "PASS"
        else:
            status = "FAIL"

    except Exception as error:
        duration = round(time.time() - start_time, 2)
        status = "ERROR"
        return_code = ""
        print(f"Execution error: {error}")

    results.append((script, status, duration, return_code))


# Consolidated report
print("\n\n")
print("=" * 75)
print("             CONSOLIDATED DATA QUALITY REPORT")
print("=" * 75)

print(f"{'TEST NAME':45} {'STATUS':12} {'TIME (SEC)':12}")
print("-" * 75)

for script, status, duration, return_code in results:
    print(f"{script:45} {status:12} {duration:<12}")

total = len(results)
passed = sum(1 for _, status, _, _ in results if status == "PASS")
failed = total - passed

print("-" * 75)
print(f"Total tests : {total}")
print(f"Passed      : {passed}")
print(f"Failed      : {failed}")
print("=" * 75)

if failed == 0:
    print("OVERALL RESULT: ALL DATA QUALITY TESTS PASSED")
else:
    print("OVERALL RESULT: SOME DATA QUALITY TESTS FAILED")


# Save results permanently to CSV
MONITORING_DIR.mkdir(parents=True, exist_ok=True)

file_exists = REPORT_FILE.exists() and REPORT_FILE.stat().st_size > 0

with open(REPORT_FILE, mode="a", newline="", encoding="utf-8") as csv_file:

    writer = csv.writer(csv_file)

    # Add column headings only when creating a new report
    if not file_exists:
        writer.writerow([
            "run_timestamp",
            "test_name",
            "status",
            "duration_seconds",
            "return_code"
        ])

    for script, status, duration, return_code in results:
        writer.writerow([
            run_timestamp,
            script,
            status,
            duration,
            return_code
        ])

print(f"\nExecution completed: {datetime.now()}")
print(f"Report saved to: {REPORT_FILE}")
print("=" * 75)

# Non-zero exit code if any test did not pass
if failed > 0:
    sys.exit(1)
