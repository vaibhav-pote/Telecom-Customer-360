
import subprocess
import sys
import csv
import uuid
from pathlib import Path
from datetime import datetime

PROJECT_ROOT = Path(__file__).resolve().parent
MONITORING_DIR = PROJECT_ROOT / "monitoring"

MONITORING_DIR.mkdir(exist_ok=True)

RUN_ID = str(uuid.uuid4())[:8]

LOG_FILE = MONITORING_DIR / "monitored_pipeline.log"
REPORT_FILE = MONITORING_DIR / "pipeline_stage_report.csv"

PIPELINE_STAGES = [
    {
        "name": "Bronze Ingestion",
        "script": "ingestion/bronze_ingestion.py"
    },
    {
        "name": "Bronze to Silver Transformation",
        "script": "glue_jobs/bronze_to_silver.py"
    },
    {
        "name": "Build Customer 360",
        "script": "glue_jobs/build_customer_360.py"
    },
    {
        "name": "Churn Analysis",
        "script": "glue_jobs/churn_analysis.py"
    }
]


def log(message):
    timestamp = datetime.now().isoformat(timespec="seconds")
    entry = f"[{timestamp}] [Run ID: {RUN_ID}] {message}"

    print(entry)

    with open(LOG_FILE, "a", encoding="utf-8") as file:
        file.write(entry + "\n")


def save_stage_report(stage_records):
    file_exists = REPORT_FILE.exists()

    with open(
        REPORT_FILE,
        "a",
        newline="",
        encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "run_id",
                "stage_name",
                "start_time",
                "end_time",
                "duration_seconds",
                "status",
                "error_message"
            ]
        )

        if not file_exists:
            writer.writeheader()

        writer.writerows(stage_records)


def run_pipeline():
    pipeline_start = datetime.now()
    stage_records = []

    log("=" * 60)
    log("MONITORED PIPELINE STARTED")

    for number, stage in enumerate(PIPELINE_STAGES, start=1):
        stage_name = stage["name"]
        script_path = PROJECT_ROOT / stage["script"]

        stage_start = datetime.now()
        status = "SUCCESS"
        error_message = ""

        log(f"Starting Stage {number}: {stage_name}")

        try:
            if not script_path.exists():
                raise FileNotFoundError(
                    f"Script not found: {script_path}"
                )

            result = subprocess.run(
                [sys.executable, str(script_path)],
                cwd=PROJECT_ROOT,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace"
            )

            if result.stdout:
                print(result.stdout, end="")

            if result.returncode != 0:
                status = "FAILED"
                error_message = (
                    result.stderr.strip()
                    or f"Exit code: {result.returncode}"
                )
                raise RuntimeError(error_message)

            if result.stderr:
                print(result.stderr, file=sys.stderr)

        except Exception as error:
            status = "FAILED"
            error_message = str(error)

        stage_end = datetime.now()
        duration = (stage_end - stage_start).total_seconds()

        stage_records.append({
            "run_id": RUN_ID,
            "stage_name": stage_name,
            "start_time": stage_start.isoformat(timespec="seconds"),
            "end_time": stage_end.isoformat(timespec="seconds"),
            "duration_seconds": round(duration, 2),
            "status": status,
            "error_message": error_message
        })

        log(
            f"Stage {number}: {stage_name} | "
            f"Status: {status} | "
            f"Duration: {duration:.2f} seconds"
        )

        if status == "FAILED":
            log(f"Error details: {error_message}")
            log("Pipeline stopped. Further stages were not executed.")
            break

    pipeline_end = datetime.now()
    total_duration = (
        pipeline_end - pipeline_start
    ).total_seconds()

    save_stage_report(stage_records)

    failed_stages = [
        record for record in stage_records
        if record["status"] == "FAILED"
    ]

    log("-" * 60)

    if failed_stages:
        log("PIPELINE FINISHED WITH FAILURE")
    else:
        log("PIPELINE COMPLETED SUCCESSFULLY")

    log(f"Total execution time: {total_duration:.2f} seconds")
    log(f"Stages executed: {len(stage_records)}")
    log(f"Successful stages: {sum(r['status'] == 'SUCCESS' for r in stage_records)}")
    log(f"Failed stages: {len(failed_stages)}")
    log(f"Stage report saved to: {REPORT_FILE}")
    log("=" * 60)


if __name__ == "__main__":
    run_pipeline()
