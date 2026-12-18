# Telecom Customer 360 – Project Execution Guide

## 1. Introduction

This guide provides step-by-step instructions for configuring, executing, testing and monitoring the Telecom Customer 360 and Churn Analysis data engineering project.

The project demonstrates:

- End-to-end ETL processing
- Bronze, Silver and Gold data lake architecture
- AWS S3 integration
- Local PySpark transformations
- Salesforce-style incremental ingestion
- Watermark management
- Batch control and failure recovery
- Data quality validation and quarantine handling
- Customer 360 and churn analytics
- Streamlit monitoring dashboard

## 2. Prerequisites

### Tested Environment

| Component | Tested Version |
|---|---|
| Operating System | Windows 11 |
| Python | 3.12.10 |
| Java | OpenJDK 17.0.21 |
| PySpark | 4.3.0 |
| Pandas | 2.3.3 |
| AWS CLI | 2.43.3 |
| Git | 2.54.0 |
| IDE | Visual Studio Code |

These versions represent the tested development environment rather than mandatory minimum requirements.

An AWS account, configured AWS credentials and an accessible S3 bucket are required for cloud storage operations.

The incremental ingestion simulation can be executed locally without AWS.

## 3. Clone the Repository

Open PowerShell and execute:

```powershell
git clone https://github.com/vaibhav-pote/Telecom-Customer-360.git

cd Telecom-Customer-360
```

Open the project in Visual Studio Code:

```powershell
code .
```

## 4. Configure the Python Environment

Create a virtual environment:

```powershell
python -m venv .venv
```

Activate the virtual environment:

```powershell
.\.venv\Scripts\Activate.ps1
```

If PowerShell blocks activation, allow script execution for the current terminal session:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
```

Install project dependencies:

```powershell
python -m pip install -r requirements.txt
```

Verify dependency compatibility:

```powershell
python -m pip check
```

Expected result:

```text
No broken requirements found.
```

Verify Python, Java and AWS CLI:

```powershell
python --version
java -version
aws --version
```

Verify PySpark:

```powershell
python -c "import pyspark; print(pyspark.__version__)"
```

## 5. Configure AWS S3

Configure AWS authentication using an authorized AWS CLI profile, AWS IAM Identity Center or another supported credential mechanism.

For standard AWS CLI credential configuration:

```powershell
aws configure
```

Verify authentication:

```powershell
aws sts get-caller-identity
```

Create or use a dedicated S3 bucket for this project.

Configure the bucket name as an environment variable:

```powershell
$env:TELECOM_S3_BUCKET = "your-unique-s3-bucket-name"
```

Replace the placeholder with your actual bucket name.

Verify bucket access:

```powershell
aws s3 ls "s3://$env:TELECOM_S3_BUCKET/"
```

The configured AWS identity must have appropriate permissions to list the bucket and read, upload and delete objects within the project's designated prefixes.

S3 bucket versioning is recommended to protect previous object versions during snapshot replacement.

Important considerations:

- Never commit AWS credentials to GitHub.
- Configure the environment variable in every new PowerShell session.
- Use a dedicated project bucket or dedicated project prefixes.
- Silver and Gold synchronization removes obsolete matching CSV files.
- Quarantine files are retained for historical analysis.
- S3 storage, requests and retained object versions may incur AWS charges.

## 6. Source Dataset Preparation

The repository includes five synthetic telecom datasets.

| Dataset | Source File |
|---|---|
| Customers | datasets/customers/customers.csv |
| Subscriptions | datasets/subscriptions/subscriptions.csv |
| Billing | datasets/billing/billing.csv |
| Usage | datasets/usage/usage.csv |
| Support | datasets/support/support.csv |

The baseline dataset contains 1,000 records per source file, resulting in 5,000 source records.

No real customer information is required.

## 7. Execute Bronze Ingestion

Run the Bronze ingestion script:

```powershell
python ingestion/bronze_ingestion.py
```

The script performs:

- Source file availability validation
- Empty file validation
- CSV readability validation
- Source record counting
- Local Bronze file creation
- SHA-256 checksum verification for local copies
- S3 upload
- S3 object size verification
- Ingestion summary generation

Local Bronze output:

```text
data_lake/bronze/
```

S3 Bronze output:

```text
bronze/customers/
bronze/subscriptions/
bronze/billing/
bronze/usage/
bronze/support/
```

Ingestion summary:

```text
data_lake/bronze/ingestion_summary.csv
```

Expected baseline results:

| Metric | Expected Result |
|---|---:|
| Datasets processed | 5 |
| Source records | 5,000 |
| Successful dataset uploads | 5 |
| Local checksum validation | PASS |
| S3 object size validation | PASS |

## 8. Execute the Main PySpark Pipeline

Run the orchestration script:

```powershell
python run_spark_pipeline.py
```

The orchestrator executes the following transformation stages:

```text
glue_jobs/bronze_to_silver_spark.py
glue_jobs/build_customer_360_spark.py
glue_jobs/churn_analysis_spark.py
```

### Bronze to Silver Processing

This stage performs data cleaning, validation, duplicate handling and quarantine processing.

Valid records are written to the Silver layer, while rejected records are written to the Quarantine layer.

### Customer 360 Processing

This stage combines customer, subscription, billing, usage and support information into a consolidated customer-level dataset.

### Churn Analysis

This stage generates customer churn summaries grouped by country and subscription plan.

### Local Output Locations

```text
data_lake/silver_spark/
data_lake/quarantine_spark/
data_lake/gold_spark/
```

### S3 Output Locations

```text
silver/
quarantine/
gold/customer_360/
gold/churn_by_country/
gold/churn_by_plan/
```

The tested Spark pipeline publishes CSV output files to S3.

### Pipeline Execution Log

```text
monitoring/spark_orchestration.log
```

## 9. Expected Main Pipeline Results

The following results were observed during successful execution using the baseline synthetic datasets.

| Metric | Observed Result |
|---|---:|
| Bronze records | 5,000 |
| Silver records | 5,000 |
| Quarantined records | 0 |
| Customer 360 records | 1,000 |
| Unique customer IDs | 1,000 |
| Customer 360 columns | 20 |
| Missing customer IDs | 0 |
| Churned customers | 516 |
| Overall churn rate | 51.60% |
| Pipeline status | SUCCESS |

The churn rate reflects synthetic project data and is not representative of an actual telecom business.

## 10. S3 Snapshot Management

Silver and Gold outputs use snapshot replacement to prevent obsolete Spark-generated CSV files from accumulating across repeated executions.

Quarantine outputs retain historical files.

The implementation uses AWS CLI synchronization with deletion enabled only for Silver and Gold output prefixes.

Verify the published outputs:

```powershell
aws s3 ls "s3://$env:TELECOM_S3_BUCKET/silver/" --recursive

aws s3 ls "s3://$env:TELECOM_S3_BUCKET/gold/" --recursive

aws s3 ls "s3://$env:TELECOM_S3_BUCKET/quarantine/" --recursive
```

Repeated pipeline executions were tested successfully.

Snapshot replacement is not an atomic publication mechanism. Concurrent readers or writers may require additional coordination in a production environment.

## 11. Initialize the Incremental Ingestion Environment

The incremental ingestion module simulates Salesforce customer extraction and target loading using local CSV files.

It operates independently of the main PySpark transformation pipeline.

Run the following commands in order:

```powershell
python ingestion/prepare_salesforce_source.py

python ingestion/initialize_incremental_target.py

python ingestion/initialize_watermark.py

python ingestion/create_batch_control.py
```

These scripts initialize:

| Runtime File | Purpose |
|---|---|
| datasets/test_data/salesforce_customers.csv | Simulated Salesforce source |
| datasets/test_data/loaded_customers.csv | Simulated target |
| ingestion/watermark.json | Last successful extraction timestamp |
| ingestion/batch_control.csv | Batch execution history |

Existing initialized state is preserved rather than overwritten.

For a fresh environment, the initial source and target contain 1,000 customer records.

## 12. Execute Incremental Ingestion

### Step 1: Verify Initial Extraction

```powershell
python ingestion/extract_incremental.py
```

For a newly initialized environment without source changes, the expected extracted record count is zero.

### Step 2: Simulate Salesforce Changes

```powershell
python ingestion/simulate_salesforce_changes.py
```

The script generates:

- Five new customer records
- Five updated customer records
- New system modification timestamps

### Step 3: Extract Incremental Records

```powershell
python ingestion/extract_incremental.py
```

The extraction selects records whose system_modstamp is greater than the last successful watermark.

Expected extracted records:

```text
10
```

### Step 4: Validate the Incremental Batch

```powershell
python ingestion/validate_incremental_batch.py
```

Validation includes:

- Missing customer IDs
- Duplicate customer IDs
- Invalid timestamps
- Records at or below the current watermark

Continue only after successful validation.

### Step 5: Load the Incremental Batch

```powershell
python ingestion/simulate_successful_load.py
```

The script implements local UPSERT logic using customer_id as the business key.

For a fresh environment:

| Metric | Expected Result |
|---|---:|
| Initial target records | 1,000 |
| Incremental records | 10 |
| New inserts | 5 |
| Matched existing records | 5 |
| Final target records | 1,005 |
| Duplicate customer IDs | 0 |

### Step 6: Register Successful Batch

```powershell
python ingestion/record_successful_batch.py
```

The script generates a deterministic batch ID, verifies loaded records and records successful execution in the batch control file.

### Step 7: Advance the Watermark

```powershell
python ingestion/update_watermark.py
```

The watermark advances only after the batch has been successfully registered and target records have been verified.

### Step 8: Archive the Processed Batch

```powershell
python ingestion/archive_processed_batch.py
```

Processed batches are stored in:

```text
datasets/test_data/batches/
```

### Step 9: Verify Duplicate Extraction Prevention

```powershell
python ingestion/extract_incremental.py
```

Expected result when no additional source changes exist:

```text
Records extracted: 0
```

## 13. Test Failure Recovery

Execute this scenario only after completing the preceding incremental workflow successfully.

Generate and extract a new batch:

```powershell
python ingestion/simulate_salesforce_changes.py

python ingestion/extract_incremental.py

python ingestion/validate_incremental_batch.py
```

Simulate a failed target load:

```powershell
python ingestion/simulate_failed_batch.py
```

The failure simulation:

- Registers the batch with FAILED status
- Preserves the failed batch
- Prevents watermark advancement
- Leaves existing target records unchanged

Failed batch files are stored in:

```text
datasets/test_data/failed_batches/
```

Recover the failed batch:

```powershell
python ingestion/recover_failed_batch.py
```

The recovery script reuses the preserved batch, executes UPSERT logic, verifies recovered records and updates the existing batch status to SUCCESS.

Complete the recovery workflow:

```powershell
python ingestion/update_watermark.py

python ingestion/archive_processed_batch.py

python ingestion/extract_incremental.py
```

Expected results:

- Failed batch recovered successfully
- Batch status changed from FAILED to SUCCESS
- No duplicate customer IDs
- Watermark advanced after successful recovery
- Zero additional extracted records when no new changes exist

This is a controlled local failure simulation, not an actual Redshift connection failure.

## 14. Execute Data Quality Tests

Run the master data quality test runner:

```powershell
python tests/data_quality/run_all_data_quality_tests.py
```

The configured test suite includes:

| Test | Validation |
|---|---|
| Customer data quality | Invalid customer records |
| Subscription referential integrity | Invalid customer references |
| Subscription primary key | Duplicate subscription IDs |
| Billing primary key | Duplicate billing IDs |
| Usage primary key | Duplicate usage IDs |
| Support primary key | Duplicate support IDs |

The previously verified test execution produced six passed tests and zero failed tests.

The test report is generated at:

```text
monitoring/data_quality_test_report.csv
```

The report contains test names, execution timestamps, statuses, durations and return codes.

## 15. Launch the Monitoring Dashboard

Execute:

```powershell
python -m streamlit run monitoring/data_quality_dashboard.py
```

Open the dashboard in a browser:

```text
http://localhost:8501
```

Dashboard features include:

- Total test executions
- Passed and failed test counts
- Test pass rate
- Test status distribution
- Average execution duration
- Historical execution trends
- Detailed execution history
- CSV report download
- Automatic refresh every 30 seconds

Automatic refresh reloads the dashboard data. It does not execute new data quality tests.

Press Ctrl+C in the terminal to stop the dashboard.

## 16. Troubleshooting

| Issue | Recommended Action |
|---|---|
| Python package not found | Activate the virtual environment and install requirements |
| Java or Spark startup error | Verify Java installation and environment configuration |
| AWS authentication error | Verify AWS CLI credentials or profile |
| S3 AccessDenied error | Review IAM permissions and bucket policies |
| S3 bucket configuration error | Set TELECOM_S3_BUCKET |
| Bronze input file missing | Execute Bronze ingestion before the Spark pipeline |
| Incremental target missing | Execute the initialization scripts in order |
| Zero incremental records | Verify whether source changes exist after the watermark |
| Timestamp comparison mismatch | Normalize equivalent datetime representations before comparison |
| Dashboard report missing | Execute the data quality test runner |
| Dashboard port already in use | Stop the existing dashboard or select another port |

## 17. Implementation Scope and Limitations

| Component | Implementation Status |
|---|---|
| Synthetic telecom datasets | Implemented |
| Bronze ingestion | Implemented |
| AWS S3 integration | Implemented |
| Local PySpark transformations | Implemented |
| Silver and Gold processing | Implemented |
| Customer 360 and churn analytics | Implemented |
| Data quality and quarantine | Implemented |
| Incremental ingestion | Local simulation |
| Batch management and recovery | Local simulation |
| Streamlit monitoring | Implemented |
| Live Salesforce integration | Proposed |
| SnapLogic integration | Proposed |
| AWS Glue deployment | Proposed |
| Amazon Redshift deployment | Proposed |
| Amazon CloudWatch integration | Proposed |

The incremental workflow has been tested in an isolated directory using the existing Python environment.

The main pipeline, S3 uploads, incremental processing, failure recovery and data quality checks have been tested during development.

A complete fresh-clone execution with a newly installed environment has not been independently verified.

The local incremental implementation assumes sequential batch processing. Production-grade concurrent execution, transactional coordination, late-arriving record handling and timestamp boundary management require additional engineering.

## 18. Security and Operational Practices

- Store AWS credentials outside the repository.
- Use least-privilege IAM permissions.
- Use synthetic datasets for public demonstrations.
- Exclude virtual environments and generated runtime state from Git.
- Preserve failed batches for controlled recovery.
- Validate source-to-target record consistency.
- Advance watermarks only after verified successful loading.
- Monitor AWS usage and retained S3 object versions.
- Review snapshot deletion behavior before executing against an existing bucket.

## 19. Conclusion

The Telecom Customer 360 project demonstrates practical data engineering concepts through a working local PySpark pipeline, AWS S3 storage integration, incremental ingestion simulation, data quality validation, failure recovery and monitoring.

The proposed enterprise architecture provides a foundation for future deployment using Salesforce, SnapLogic, AWS Glue, Amazon Redshift and Amazon CloudWatch.