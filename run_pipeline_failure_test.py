
import subprocess
import sys
from pathlib import Path
from datetime import datetime

PROJECT_ROOT = Path(__file__).resolve().parent
LOG_FILE = PROJECT_ROOT / "monitoring" / "failure_test.log"

PIPELINE_STAGES = [
    {
        "name": "Bronze Ingestion",
        "script": "ingestion/bronze_ingestion.py"
    },
    {
        "name": "Simulated Failure",
        "script": "tests/data_quality/simulate_stage_failure.py"
    },
    {
        "name": "Build Customer 360",
        "script": "glue_jobs/build_customer_360.py"
    }
]


def log(message):
    timestamp = datetime.now().isoformat(timespec="seconds")
    entry = f"[{timestamp}] {message}"

    print(entry)

    with open(LOG_FILE, "a", encoding="utf-8") as file:
        file.write(entry + "\n")


def run_pipeline():
    log("FAILURE TEST PIPELINE STARTED")

    for number, stage in enumerate(PIPELINE_STAGES, start=1):
        name = stage["name"]
        script = PROJECT_ROOT / stage["script"]

        log(f"Starting Stage {number}: {name}")

        result = subprocess.run(
            [sys.executable, str(script)],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace"
        )

        if result.stdout:
            print(result.stdout, end="")

        if result.stderr:
            print(result.stderr, end="", file=sys.stderr)

        if result.returncode != 0:
            log(f"PIPELINE FAILED at Stage {number}: {name}")
            log(f"Exit code: {result.returncode}")
            log("Further stages were not executed.")
            return

        log(f"Stage {number} completed: {name}")

    log("FAILURE TEST PIPELINE COMPLETED")


if __name__ == "__main__":
    run_pipeline()
