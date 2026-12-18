
import subprocess
import sys
import os
from pathlib import Path
from datetime import datetime

PROJECT_ROOT = Path(__file__).resolve().parent
BUCKET_NAME = os.getenv("TELECOM_S3_BUCKET", "").strip()

if not BUCKET_NAME:
    raise ValueError(
        "TELECOM_S3_BUCKET environment variable is not configured."
    )

BUCKET = f"s3://{BUCKET_NAME}"

# Use the Python interpreter from the active virtual environment
PYTHON = sys.executable

# Configure PySpark
os.environ["PYSPARK_PYTHON"] = PYTHON
os.environ["PYSPARK_DRIVER_PYTHON"] = PYTHON

LOG_DIR = PROJECT_ROOT / "monitoring"
LOG_DIR.mkdir(exist_ok=True)

LOG_FILE = LOG_DIR / "spark_orchestration.log"


def log(message):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{timestamp}] {message}"

    print(line)

    with open(LOG_FILE, "a", encoding="utf-8") as file:
        file.write(line + "\n")


def run_python_script(script_name):
    script_path = PROJECT_ROOT / script_name

    if not script_path.exists():
        raise FileNotFoundError(f"Script not found: {script_path}")

    log(f"STARTED: {script_name}")

    subprocess.run(
        [PYTHON, str(script_path)],
        cwd=PROJECT_ROOT,
        check=True,
        env=os.environ.copy()
    )

    log(f"COMPLETED: {script_name}")



def upload_csv(local_folder, s3_folder):
    local_path = PROJECT_ROOT / local_folder

    # Validate output directory
    if not local_path.is_dir():
        raise FileNotFoundError(
            f"Output folder not found: {local_path}"
        )

    # Verify Spark output files
    csv_files = list(local_path.glob("part-*.csv"))

    if not csv_files:
        raise ValueError(
            f"No Spark CSV output files found: {local_path}"
        )

    log(f"Uploading {local_folder} to S3")
    log(f"Local CSV files found: {len(csv_files)}")

    command = [
        "aws", "s3", "sync",
        str(local_path),
        f"{BUCKET}/{s3_folder}/",
        "--exclude", "*",
        "--include", "part-*.csv"
    ]

    # Remove stale files only from snapshot layers
    if s3_folder.startswith(("silver/", "gold/")):
        command.append("--delete")
        log("Snapshot replacement enabled")
    else:
        log("Historical file retention enabled")

    subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        check=True
    )

    log(f"Upload completed: {s3_folder}")


def main():
    log("=" * 60)
    log("TELECOM CUSTOMER 360 - PYSPARK PIPELINE STARTED")
    log("=" * 60)

    try:
        # Stage 1: Bronze to Silver and Quarantine
        run_python_script("glue_jobs/bronze_to_silver_spark.py")

        # Upload Silver and Quarantine outputs
        for dataset in [
            "customers",
            "subscriptions",
            "billing",
            "usage",
            "support"
        ]:
            upload_csv(
                f"data_lake/silver_spark/{dataset}",
                f"silver/{dataset}"
            )

            upload_csv(
                f"data_lake/quarantine_spark/{dataset}",
                f"quarantine/{dataset}"
            )

        # Stage 2: Build Customer 360
        run_python_script("glue_jobs/build_customer_360_spark.py")

        # Stage 3: Churn Analysis
        run_python_script("glue_jobs/churn_analysis_spark.py")

        # Upload Gold outputs
        for dataset in [
            "customer_360",
            "churn_by_country",
            "churn_by_plan"
        ]:
            upload_csv(
                f"data_lake/gold_spark/{dataset}",
                f"gold/{dataset}"
            )

        log("=" * 60)
        log("PIPELINE STATUS: SUCCESS")
        log("=" * 60)

    except Exception as error:
        log("=" * 60)
        log("PIPELINE STATUS: FAILED")
        log(f"ERROR: {error}")
        log("=" * 60)

        raise


if __name__ == "__main__":
    main()
