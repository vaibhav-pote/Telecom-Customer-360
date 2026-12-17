
import subprocess
import sys
from pathlib import Path
from datetime import datetime

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parent

# Pipeline execution log
LOG_DIR = PROJECT_ROOT / "monitoring"
LOG_DIR.mkdir(parents=True, exist_ok=True)

LOG_FILE = LOG_DIR / "pipeline_execution.log"

# Pipeline stages in execution order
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


def write_log(message):
    """Write a message to the pipeline log."""
    timestamp = datetime.now().isoformat(timespec="seconds")
    log_message = f"[{timestamp}] {message}"

    print(log_message)

    with open(LOG_FILE, "a", encoding="utf-8") as file:
        file.write(log_message + "\n")


def run_pipeline():
    """Execute all pipeline stages sequentially."""

    pipeline_start = datetime.now()

    write_log("=" * 60)
    write_log("TELECOM CUSTOMER 360 PIPELINE STARTED")
    write_log("=" * 60)

    try:
        for stage_number, stage in enumerate(
            PIPELINE_STAGES, start=1
        ):

            stage_name = stage["name"]
            script_path = PROJECT_ROOT / stage["script"]

            write_log(
                f"Starting Stage {stage_number}: {stage_name}"
            )

            if not script_path.exists():
                raise FileNotFoundError(
                    f"Script not found: {script_path}"
                )

            # Execute the script using the current Python interpreter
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

            if result.stderr:
                print(result.stderr, file=sys.stderr)

            if result.returncode != 0:
                raise RuntimeError(
                    f"Stage failed: {stage_name}. "
                    f"Exit code: {result.returncode}"
                )

            write_log(
                f"Stage {stage_number} completed: {stage_name}"
            )

        pipeline_end = datetime.now()
        duration = (pipeline_end - pipeline_start).total_seconds()

        write_log("=" * 60)
        write_log("PIPELINE COMPLETED SUCCESSFULLY")
        write_log(f"Total execution time: {duration:.2f} seconds")
        write_log("=" * 60)

    except Exception as error:
        write_log(f"PIPELINE FAILED: {error}")
        write_log("Further stages were not executed.")
        raise


if __name__ == "__main__":
    run_pipeline()
