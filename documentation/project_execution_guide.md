# Telecom Customer 360 – Project Execution Guide

## 1. Prerequisites

Ensure the following tools are installed:

- Python
- Java
- Visual Studio Code
- Git (optional)
- AWS account (for S3 integration)

## 2. Open the Project

Open the Telecom_Customer_360 project folder in Visual Studio Code.

Activate the virtual environment using PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

## 3. Install Dependencies

Install the required Python packages:

```powershell
python -m pip install -r requirements.txt
```

Note: The requirements.txt file must contain the project's dependencies.

## 4. Execute Data Quality Tests

Run the master data quality test runner:

```powershell
python monitoring/run_all_data_quality_tests.py
```

The test runner executes the configured data quality checks and updates the execution report.

## 5. View the Data Quality Report

The report is generated at:

```text
monitoring/data_quality_test_report.csv
```

It contains test execution timestamps, test names, statuses, durations, and return codes.

## 6. Launch the Monitoring Dashboard

Run the following command from the project root:

```powershell
streamlit run monitoring/data_quality_dashboard.py
```

Open the local dashboard in your browser:

```text
http://localhost:8501
```

## 7. Dashboard Features

The dashboard provides:

- Total test executions
- Passed and failed test counts
- Pass rate
- Test status distribution
- Average execution time
- Historical execution trend
- Execution history
- CSV report download
- Automatic refresh every 30 seconds

## 8. Important Notes

- The project uses synthetic telecom datasets.
- PySpark transformations are executed locally.
- AWS S3 is used for cloud storage.
- The dashboard reads the generated CSV report.
- Automatic dashboard refresh does not trigger new data quality tests.
- SnapLogic, AWS Glue, Amazon Redshift, and CloudWatch are part of the proposed production architecture, not fully deployed services in this implementation.
