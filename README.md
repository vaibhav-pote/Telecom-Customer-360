# Telecom Customer 360 and Churn Analysis

**End-to-End Data Engineering Portfolio Project | Python | PySpark | AWS S3 | ETL | Data Quality**

## 1. Project Overview

An end-to-end Data Engineering portfolio project designed to consolidate telecom customer information into a centralized Customer 360 platform and support customer churn analysis.

The project demonstrates automated data ingestion, medallion architecture, local PySpark transformations, AWS S3 integration, incremental ingestion, watermark management, idempotent UPSERT, batch recovery, data quality validation and pipeline monitoring.

The implementation consists of two independent workflows:

- Main ETL pipeline for Customer 360 and churn analytics.
- Salesforce-style incremental ingestion and failure recovery simulation.

## 2. Project Highlights

The following results were verified during development using synthetic telecom datasets.

| Metric | Verified Result |
|---|---:|
| Source datasets | 5 |
| Baseline source records | 5,000 |
| Valid Silver records | 5,000 |
| Customer 360 records | 1,000 |
| Customer 360 columns | 20 |
| Duplicate Customer 360 IDs | 0 |
| Churned customers | 516 |
| Synthetic churn rate | 51.60% |
| Automated data quality tests passed | 6/6 |
| Fresh incremental batch records | 10 |
| Incremental target records after first batch | 1,005 |
| Incremental source-to-target reconciliation | 100% after timestamp normalization |
| Duplicate incremental target IDs | 0 |
| Records extracted after watermark advancement | 0 |
| Failed batch recovery | Passed |
| Existing runtime state protection | Passed |

These results represent development-scale testing and synthetic data, not production business metrics or enterprise-scale performance benchmarks.

## 3. Business Objectives

- Consolidate customer information from multiple source systems.
- Establish a layered data lake architecture.
- Reduce redundant downstream processing through incremental ingestion.
- Improve data reliability through automated quality checks.
- Build a unified Customer 360 analytical dataset.
- Support customer churn analysis and retention strategies.
- Monitor pipeline execution and data quality.
- Demonstrate recoverable and repeatable data processing.

## 4. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data ingestion and pipeline development |
| PySpark | Distributed data processing and transformations |
| Amazon S3 | Cloud data lake storage |
| AWS CLI | S3 uploads, synchronization and object verification |
| Boto3 | AWS SDK dependency |
| Pandas | Incremental processing, validation and reporting |
| CSV | Verified source and pipeline output format |
| Faker | Synthetic data generation |
| Streamlit | Interactive data quality monitoring |
| Git | Version control |
| GitHub | Source code repository |
| VS Code | Development environment |

## 5. Project Architecture

### Implemented Main ETL Pipeline

```mermaid
flowchart TD
    A[Five Synthetic Telecom Datasets] --> B[Automated Bronze Ingestion]
    B --> C[Local Bronze Layer]
    B --> S1[Amazon S3 Bronze]
    C --> D[Local PySpark Processing]
    D --> E{Data Quality Validation}
    E -->|Valid Records| F[Silver Layer]
    E -->|Invalid Records| G[Quarantine Layer]
    F --> H[Customer 360 Transformation]
    H --> I[Gold Customer 360]
    I --> J[Churn Analysis]
    J --> K[Gold Churn Summaries]
    F --> S2[Amazon S3 Silver]
    G --> S3[Amazon S3 Quarantine]
    I --> S4[Amazon S3 Gold]
    K --> S4
    D -.-> L[Pipeline Execution Logs]
    T[Automated Data Quality Tests] --> M[CSV Test Report]
    M --> N[Streamlit Dashboard]
```

The main pipeline processes synthetic source files using local PySpark and publishes the resulting datasets to Amazon S3.

### Implemented Incremental Ingestion Simulation

```mermaid
flowchart TD
    A[Simulated Salesforce Source] --> B[Watermark Based Extraction]
    W[Last Successful Watermark] --> B
    B --> C[Incremental Batch Validation]
    C -->|Valid Batch| D[Local Target UPSERT]
    C -->|Invalid Batch| R[Reject Batch]
    D --> E[Target Record Verification]
    E --> F[Register Successful Batch]
    F --> G[Advance Watermark]
    G --> H[Archive Processed Batch]
    G -.-> W
    B -.->|Controlled Failure Simulation| I[Register Failed Batch]
    I --> J[Preserve Failed Batch]
    J --> K[Recovery Process]
    K --> D
    F --> L[Batch Control History]
    I --> L
```

The incremental module operates independently of the main ETL pipeline. It simulates source changes, incremental extraction, target loading and recovery using local CSV files.

### Proposed Production Architecture

```mermaid
flowchart LR
    A[Salesforce] --> B[SnapLogic]
    B --> C[Amazon S3 Bronze]
    C --> D[AWS Glue PySpark]
    D --> E[Amazon S3 Silver]
    E --> F[Amazon S3 Gold]
    F --> G[Amazon Redshift]
    G --> H[Business Analytics]
    D -.-> I[Amazon CloudWatch]
```

The production architecture represents a proposed enterprise deployment. Live Salesforce, SnapLogic, AWS Glue, Amazon Redshift and CloudWatch integrations are not deployed in the current portfolio implementation.

## 6. Source Datasets

| Dataset | Description | Baseline Records |
|---|---|---:|
| Customers | Customer demographics and account information | 1,000 |
| Subscriptions | Subscription plans and service details | 1,000 |
| Billing | Customer billing information | 1,000 |
| Usage | Telecom service consumption | 1,000 |
| Support | Customer support interactions | 1,000 |
| **Total** | | **5,000** |

All source datasets are synthetic and generated for development and testing purposes.

## 7. Medallion Architecture

### Bronze Layer

- Stores raw source data.
- Validates source file availability and readability.
- Creates local Bronze files automatically.
- Verifies local source-to-Bronze copies using SHA-256 checksums.
- Uploads raw datasets to Amazon S3.
- Verifies uploaded object sizes.
- Generates ingestion summaries.

### Silver Layer

- Cleans and standardizes source records.
- Performs primary key and data quality validation.
- Handles duplicate and invalid records.
- Prepares validated datasets for analytical processing.

### Gold Layer

- Stores curated Customer 360 datasets.
- Generates customer churn summaries.
- Supports customer profiling and analytical reporting.

### Quarantine Layer

- Isolates rejected records.
- Preserves data quality investigation information.
- Prevents rejected records from entering curated datasets.

## 8. AWS S3 Integration and Reliability

The project uses a centralized environment variable to configure the destination S3 bucket.

```powershell
$env:TELECOM_S3_BUCKET = "your-unique-s3-bucket-name"
```

S3 reliability features include:

- Automated Bronze dataset uploads.
- Uploaded object size verification.
- Spark output file availability checks.
- Silver and Gold snapshot replacement.
- Removal of obsolete matching Spark CSV files.
- Historical Quarantine file retention.
- Pipeline execution logging.
- Error propagation when an upload fails.

Repeated pipeline executions verified that obsolete Silver and Gold CSV files do not accumulate.

| S3 Layer | Publication Strategy |
|---|---|
| Bronze | Raw dataset upload |
| Silver | Snapshot replacement |
| Gold | Snapshot replacement |
| Quarantine | Historical file retention |

S3 bucket versioning was enabled in the development environment to protect previous object versions.

Snapshot replacement is not atomic. Production implementations require additional coordination for concurrent readers, writers and recovery.

## 9. Incremental Data Ingestion

The project simulates Salesforce-style incremental ingestion using the system_modstamp field.

Key capabilities include:

- Initial full target load.
- Watermark initialization.
- Existing state preservation.
- Dynamic source change simulation.
- Identification of new and modified records.
- Incremental batch validation.
- Deterministic batch ID generation.
- Customer ID-based UPSERT.
- Target record verification.
- Watermark advancement after successful processing.
- Processed batch archival.

### Verified Incremental Processing Results

| Metric | Result |
|---|---:|
| Initial source records | 1,000 |
| New customer records | 5 |
| Updated customer records | 5 |
| Source records after changes | 1,005 |
| Incrementally extracted records | 10 |
| Unchanged records excluded | 995 |
| Final target records | 1,005 |
| Duplicate target customer IDs | 0 |

Approximately 99% of the source records were excluded from downstream batch processing in this test.

The current extraction implementation reads the local source CSV before applying the watermark filter. This result does not represent a measured reduction in source I/O or execution time.

## 10. Batch Management, Idempotency and Failure Recovery

The project includes a batch control framework for tracking incremental execution.

### Batch Management

- Deterministic batch identifiers based on batch content.
- Successful and failed batch tracking.
- Extracted and loaded record counts.
- Batch watermark tracking.
- Execution timestamps.
- Error message recording.

### Idempotent Processing

Reprocessing the same incremental batch was tested successfully.

The UPSERT logic updates matching customer IDs rather than inserting duplicate records.

Repeated successful batch registration and watermark advancement are handled without creating duplicate batch history or advancing an already processed watermark.

### Failure Recovery

The controlled failure simulation demonstrates:

- Failed batch registration.
- Failed batch preservation.
- Protection of existing target records.
- Prevention of premature watermark advancement.
- Recovery using the original failed batch.
- Target reconciliation after recovery.
- Batch status transition from FAILED to SUCCESS.

The recovery mechanism was successfully verified using local simulated target loading.

The current implementation assumes sequential processing and does not provide a distributed transaction across all runtime files.

## 11. Customer 360 Implementation

The Customer 360 transformation consolidates information from:

- Customer demographics.
- Subscription plans.
- Billing information.
- Service usage.
- Customer support interactions.

The resulting analytical dataset contains 1,000 unique customer records and 20 columns in the tested baseline execution.

This unified dataset supports customer profiling, subscription analysis, billing analysis, service usage analysis and customer retention reporting.

## 12. Churn Analysis

The Gold layer contains the following analytical datasets:

| Dataset | Purpose |
|---|---|
| customer_360 | Consolidated customer-level analytical dataset |
| churn_by_country | Customer churn analysis by country |
| churn_by_plan | Customer churn analysis by subscription plan |

### Verified Churn Summary

| Metric | Result |
|---|---:|
| Total customers | 1,000 |
| Churned customers | 516 |
| Non-churned customers | 484 |
| Overall churn rate | 51.60% |

The churn rate is derived from synthetic project data.

The implementation focuses on data engineering and analytical data preparation rather than a deployed machine learning prediction model.

## 13. Data Quality Framework

The project includes automated data quality validation and testing.

| Automated Test | Verified Status |
|---|---|
| Customer data quality | PASS |
| Subscription referential integrity | PASS |
| Subscription primary key | PASS |
| Billing primary key | PASS |
| Usage primary key | PASS |
| Support primary key | PASS |

The framework demonstrates:

- Primary key validation.
- Duplicate detection.
- Invalid record identification.
- Referential integrity validation.
- Quarantine handling.
- Record count reconciliation.

The test execution report contains test names, timestamps, statuses, durations and return codes.

Report location:

`monitoring/data_quality_test_report.csv`

## 14. Monitoring Dashboard

An interactive Streamlit dashboard provides visibility into data quality test execution.

Dashboard features include:

- Total test executions.
- Passed and failed test counts.
- Overall pass percentage.
- Test status distribution.
- Average execution duration.
- Historical execution trends.
- Detailed test execution history.
- CSV report download.
- Automatic refresh every 30 seconds.

The dashboard reloads the latest available CSV report. Automatic refresh does not execute new data quality tests.

### Dashboard Overview

The monitoring dashboard recorded 12 successful test executions
across two historical runs, with zero failures and a 100% pass rate.

![Data Quality Monitoring Dashboard](documentation/images/data_quality_dashboard.png)

### Execution History and Test Results

The latest test run successfully completed all six automated
data quality tests.

![Data Quality Execution History](documentation/images/data_quality_history.png)

## 15. Project Structure

```text
Telecom-Customer-360/
|
|-- datasets/
|   |-- customers/
|   |-- subscriptions/
|   |-- billing/
|   |-- usage/
|   |-- support/
|
|-- documentation/
|   |-- project_architecture.md
|   |-- project_execution_guide.md
|
|-- glue_jobs/
|   |-- bronze_to_silver_spark.py
|   |-- build_customer_360_spark.py
|   |-- churn_analysis_spark.py
|
|-- ingestion/
|   |-- bronze_ingestion.py
|   |-- prepare_salesforce_source.py
|   |-- initialize_incremental_target.py
|   |-- initialize_watermark.py
|   |-- create_batch_control.py
|   |-- simulate_salesforce_changes.py
|   |-- extract_incremental.py
|   |-- validate_incremental_batch.py
|   |-- simulate_successful_load.py
|   |-- record_successful_batch.py
|   |-- update_watermark.py
|   |-- archive_processed_batch.py
|   |-- simulate_failed_batch.py
|   |-- recover_failed_batch.py
|
|-- monitoring/
|   |-- data_quality_dashboard.py
|   |-- data_quality_test_report.csv
|
|-- tests/
|   |-- data_quality/
|
|-- .gitignore
|-- README.md
|-- requirements.txt
|-- run_spark_pipeline.py
|-- test_spark.py
```

This structure highlights the primary execution components. Additional development and testing scripts are available in the repository.

Generated data lake outputs, virtual environments and incremental runtime state are excluded from version control.

## 16. Getting Started

### Clone the Repository

```powershell
git clone https://github.com/vaibhav-pote/Telecom-Customer-360.git

cd Telecom-Customer-360
```

### Configure the Python Environment

```powershell
python -m venv .venv

.\.venv\Scripts\Activate.ps1

python -m pip install -r requirements.txt

python -m pip check
```

Java is required for local PySpark execution. AWS CLI and authorized AWS credentials are required for S3 integration.

### Configure AWS S3

Use an authorized AWS CLI credential mechanism and configure a dedicated project bucket.

```powershell
$env:TELECOM_S3_BUCKET = "your-unique-s3-bucket-name"

aws s3 ls "s3://$env:TELECOM_S3_BUCKET/"
```

Review the execution guide and required S3 permissions before running the pipeline.

### Execute the Main Pipeline

```powershell
python ingestion/bronze_ingestion.py

python run_spark_pipeline.py
```

Continue to the Spark pipeline only after Bronze ingestion completes successfully.

### Initialize the Incremental Workflow

```powershell
python ingestion/prepare_salesforce_source.py

python ingestion/initialize_incremental_target.py

python ingestion/initialize_watermark.py

python ingestion/create_batch_control.py
```

Follow the execution guide for incremental extraction, loading, watermark advancement, archival and failure recovery.

### Execute Data Quality Tests

```powershell
python tests/data_quality/run_all_data_quality_tests.py
```

### Launch the Monitoring Dashboard

```powershell
python -m streamlit run monitoring/data_quality_dashboard.py
```

Open:

http://localhost:8501

## 17. Project Documentation

- [Project Architecture](documentation/project_architecture.md)
- [Project Execution Guide](documentation/project_execution_guide.md)

The execution guide includes environment setup, AWS configuration, pipeline execution, incremental processing, failure recovery, expected results and troubleshooting.

## 18. Implementation Scope and Limitations

| Component | Status |
|---|---|
| Synthetic telecom datasets | Implemented |
| Automated Bronze ingestion | Implemented |
| AWS S3 integration | Implemented |
| Local PySpark transformations | Implemented |
| Silver and Gold processing | Implemented |
| S3 snapshot replacement | Implemented and tested |
| Customer 360 | Implemented |
| Churn analytics | Implemented |
| Data quality and quarantine | Implemented |
| Streamlit dashboard | Implemented locally |
| Salesforce-style incremental ingestion | Local simulation |
| Watermark and batch management | Implemented locally |
| Idempotent target UPSERT | Implemented and tested locally |
| Failed batch recovery | Implemented and tested locally |
| Fresh incremental initialization | Verified in isolated directory |
| Live Salesforce integration | Proposed |
| SnapLogic integration | Proposed |
| AWS Glue deployment | Proposed |
| Amazon Redshift integration | Proposed |
| Amazon CloudWatch integration | Proposed |

The main pipeline and incremental ingestion simulation are separate workflows.

A complete fresh-clone execution with newly installed dependencies has not been independently verified.

Production-scale performance, concurrent execution, distributed transactions, late-arriving data and timestamp boundary handling require further engineering.

## 19. Security and Operational Practices

- Use synthetic datasets for public demonstrations.
- Keep AWS credentials outside source control.
- Configure S3 destinations through environment variables.
- Use least-privilege IAM permissions.
- Exclude generated runtime files from Git.
- Preserve failed batches for controlled recovery.
- Advance watermarks only after verified successful loading.
- Enable S3 versioning where appropriate.
- Monitor AWS storage and request costs.
- Review snapshot deletion behavior before execution.

## 20. Future Enhancements

- Integrate a live Salesforce source.
- Implement SnapLogic-based ingestion.
- Connect incremental ingestion to the main ETL pipeline.
- Deploy PySpark transformations using AWS Glue.
- Introduce Parquet-based analytical storage.
- Load curated datasets into Amazon Redshift.
- Implement CloudWatch monitoring and alerts.
- Introduce workflow orchestration.
- Implement CI/CD using GitHub Actions.
- Introduce infrastructure as code.
- Implement transactional data publication.
- Perform enterprise-scale performance testing.
- Extend customer churn analytics.

## 21. Key Data Engineering Concepts Demonstrated

- End-to-end ETL development
- Medallion architecture
- Cloud data lake storage
- PySpark transformations
- Incremental data ingestion
- Watermark-based processing
- UPSERT and idempotency
- Deterministic batch identification
- Batch control and failure recovery
- Data quality validation
- Referential integrity
- Data quarantine
- Source-to-target reconciliation
- Snapshot management
- Pipeline monitoring
- Git and GitHub version control

## 22. Author

**Vaibhav Pote**

Aspiring Data Engineer

Skills: Python | SQL | PySpark | AWS | Data Engineering

GitHub: [vaibhav-pote](https://github.com/vaibhav-pote)