
import os
import shutil
import hashlib
import subprocess
import json
import pandas as pd

from pathlib import Path
from datetime import datetime


# Project configuration
PROJECT_ROOT = Path(__file__).resolve().parent.parent

SOURCE_PATH = PROJECT_ROOT / "datasets"
BRONZE_PATH = PROJECT_ROOT / "data_lake" / "bronze"

BUCKET = os.getenv("TELECOM_S3_BUCKET", "").strip()

if not BUCKET:
    raise ValueError(
        "TELECOM_S3_BUCKET environment variable is not configured."
    )

DATASETS = [
    "customers",
    "subscriptions",
    "billing",
    "usage",
    "support"
]


def log(message):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] {message}", flush=True)


def calculate_checksum(file_path):
    checksum = hashlib.sha256()

    with open(file_path, "rb") as file:
        for block in iter(lambda: file.read(65536), b""):
            checksum.update(block)

    return checksum.hexdigest()


def validate_source_files():
    validated_files = []

    for dataset in DATASETS:
        source_file = SOURCE_PATH / dataset / f"{dataset}.csv"

        if not source_file.is_file():
            raise FileNotFoundError(
                f"Source file missing: {source_file}"
            )

        if source_file.stat().st_size == 0:
            raise ValueError(
                f"Source file is empty: {source_file}"
            )

        df = pd.read_csv(source_file)

        if df.empty:
            raise ValueError(
                f"No records found: {source_file}"
            )

        validated_files.append({
            "dataset": dataset,
            "source_file": source_file,
            "record_count": len(df),
            "checksum": calculate_checksum(source_file)
        })

        log(f"Validated {dataset}: {len(df)} records")

    return validated_files


def upload_to_s3(file_path, dataset):
    s3_key = f"bronze/{dataset}/{dataset}.csv"
    s3_uri = f"s3://{BUCKET}/{s3_key}"

    log(f"Uploading to {s3_uri}")

    subprocess.run(
        ["aws", "s3", "cp", str(file_path), s3_uri],
        check=True
    )

    result = subprocess.run(
        [
            "aws", "s3api", "head-object",
            "--bucket", BUCKET,
            "--key", s3_key,
            "--output", "json"
        ],
        check=True,
        capture_output=True,
        text=True
    )

    metadata = json.loads(result.stdout)

    if metadata["ContentLength"] != file_path.stat().st_size:
        raise ValueError(
            f"S3 file size mismatch: {dataset}"
        )

    log(f"S3 file size verification passed: {dataset}")

    return s3_uri


def main():
    log("=" * 60)
    log("TELECOM CUSTOMER 360 - BRONZE INGESTION STARTED")
    log("=" * 60)

    summary = []

    try:
        validated_files = validate_source_files()

        BRONZE_PATH.mkdir(parents=True, exist_ok=True)

        for item in validated_files:
            dataset = item["dataset"]
            source_file = item["source_file"]

            bronze_file = BRONZE_PATH / f"{dataset}.csv"
            temporary_file = bronze_file.with_suffix(".csv.tmp")

            shutil.copy2(source_file, temporary_file)

            if calculate_checksum(temporary_file) != item["checksum"]:
                temporary_file.unlink(missing_ok=True)

                raise ValueError(
                    f"Checksum verification failed: {dataset}"
                )

            temporary_file.replace(bronze_file)

            log(f"Local Bronze ingestion completed: {dataset}")
            log(f"SHA-256 checksum verification passed: {dataset}")

            s3_uri = upload_to_s3(bronze_file, dataset)

            summary.append({
                "dataset": dataset,
                "record_count": item["record_count"],
                "status": "SUCCESS",
                "ingestion_time": datetime.now().isoformat(),
                "file_size_bytes": bronze_file.stat().st_size,
                "checksum_sha256": item["checksum"],
                "s3_path": s3_uri
            })

        summary_df = pd.DataFrame(summary)

        summary_path = BRONZE_PATH / "ingestion_summary.csv"
        temporary_summary = summary_path.with_suffix(".csv.tmp")

        summary_df.to_csv(temporary_summary, index=False)
        temporary_summary.replace(summary_path)

        log("=" * 60)
        log("BRONZE INGESTION SUMMARY")
        log("=" * 60)

        print(
            summary_df[
                ["dataset", "record_count", "status"]
            ].to_string(index=False)
        )

        log(f"Total datasets: {len(summary_df)}")
        log(f"Total records: {summary_df['record_count'].sum()}")
        log(f"Summary saved: {summary_path}")
        log("BRONZE INGESTION STATUS: SUCCESS")

    except Exception as error:
        log(f"ERROR: {error}")
        log("BRONZE INGESTION STATUS: FAILED")
        raise


if __name__ == "__main__":
    main()