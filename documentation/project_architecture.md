# Telecom Customer 360 – Project Architecture

## 1. Architecture Overview

The Telecom Customer 360 and Churn Analysis project demonstrates an end-to-end data engineering solution using Python, PySpark, Amazon S3 and Streamlit.

The portfolio implementation consists of two independent workflows:

- Main ETL pipeline for Customer 360 and churn analytics.
- Salesforce-style incremental ingestion and failure recovery simulation.

A proposed enterprise architecture is also included as a future deployment reference.

## 2. Implemented Main ETL Architecture

```mermaid
flowchart TD
    subgraph Sources[Source Datasets]
        A1[Customers]
        A2[Subscriptions]
        A3[Billing]
        A4[Usage]
        A5[Support]
    end

    A1 --> B[Automated Python Ingestion]
    A2 --> B
    A3 --> B
    A4 --> B
    A5 --> B

    B --> C[Local Bronze Layer]
    B --> S1[Amazon S3 Bronze]
    B -.-> M[Ingestion Summary]

    C --> D[Local PySpark Processing]
    D --> E{Data Quality Validation}

    E -->|Valid Records| F[Local Silver Layer]
    E -->|Rejected Records| G[Local Quarantine Layer]

    F --> S2[Amazon S3 Silver]
    G --> S3[Amazon S3 Quarantine]

    F --> H[Customer 360 Transformation]
    H --> I[Gold Customer 360]
    I --> J[Churn Analysis]
    J --> K[Gold Churn Summaries]

    I --> S4[Amazon S3 Gold]
    K --> S4

    D -.-> L[Pipeline Execution Logs]
```

The main pipeline uses local PySpark execution for data transformations and Amazon S3 for cloud storage.

## 3. Source Data Architecture

The project uses five synthetic telecom datasets.

| Dataset | Business Purpose | Baseline Records |
|---|---|---:|
| Customers | Customer demographics and account information | 1,000 |
| Subscriptions | Subscription plans and services | 1,000 |
| Billing | Customer billing information | 1,000 |
| Usage | Telecom service consumption | 1,000 |
| Support | Customer support interactions | 1,000 |
| Total | Combined source records | 5,000 |

Customer ID acts as the primary business identifier for customer-level integration.

All source data is synthetic.

## 4. Bronze Ingestion Architecture

```mermaid
flowchart TD
    A[Source CSV Files] --> B{Source Validation}
    B -->|Invalid Source| X[Stop Ingestion]
    B -->|Valid Source| C[Create Local Bronze Copy]
    C --> D{SHA-256 Checksum Verification}
    D -->|Failed| X
    D -->|Passed| E[Upload to Amazon S3]
    E --> F{S3 Object Size Verification}
    F -->|Failed| X
    F -->|Passed| G[Generate Ingestion Summary]
```

The Bronze ingestion module validates source files, creates local copies, verifies checksums and uploads raw datasets to Amazon S3.

Primary script:

`ingestion/bronze_ingestion.py`

Local storage:

`data_lake/bronze/`

S3 storage:

`bronze/`

The ingestion summary records dataset names, record counts, ingestion timestamps, file sizes, checksums and S3 paths.

Local checksum verification confirms source-to-Bronze copy consistency. S3 verification checks object size rather than remote SHA-256 content.

## 5. Medallion Data Lake Architecture

| Layer | Responsibility | Local Directory | S3 Prefix |
|---|---|---|---|
| Bronze | Raw source data | data_lake/bronze/ | bronze/ |
| Silver | Validated and standardized records | data_lake/silver_spark/ | silver/ |
| Gold | Curated analytical datasets | data_lake/gold_spark/ | gold/ |
| Quarantine | Rejected records | data_lake/quarantine_spark/ | quarantine/ |

### Bronze Layer

Preserves raw source records for downstream processing.

### Silver Layer

Performs data cleaning, duplicate handling, validation and standardization.

### Gold Layer

Contains business-ready Customer 360 datasets and churn summaries.

### Quarantine Layer

Isolates rejected records for investigation and prevents them from entering curated datasets.

The verified main Spark pipeline publishes CSV files to Amazon S3.

## 6. PySpark Processing and Orchestration

```mermaid
flowchart TD
    A[run_spark_pipeline.py] --> B[Bronze to Silver]
    B --> C[Upload Silver and Quarantine]
    C --> D[Build Customer 360]
    D --> E[Generate Churn Analysis]
    E --> F[Upload Gold Outputs]
    F --> G[Pipeline Success]

    B -.-> X[Failure Logging]
    C -.-> X
    D -.-> X
    E -.-> X
    F -.-> X
```

| Script | Responsibility |
|---|---|
| run_spark_pipeline.py | Pipeline orchestration and S3 publication |
| glue_jobs/bronze_to_silver_spark.py | Data cleaning and quality validation |
| glue_jobs/build_customer_360_spark.py | Customer-level data consolidation |
| glue_jobs/churn_analysis_spark.py | Churn analytics |

The orchestrator executes the transformation stages sequentially and propagates execution failures.

Pipeline execution log:

`monitoring/spark_orchestration.log`

Despite the glue_jobs directory name, these scripts are currently executed using local PySpark rather than deployed AWS Glue jobs.

## 7. Customer 360 Architecture

```mermaid
flowchart TD
    A[Validated Customers] --> F[Customer Level Integration]
    B[Validated Subscriptions] --> F
    C[Validated Billing] --> F
    D[Validated Usage] --> F
    E[Validated Support] --> F

    F --> G[Customer 360 Dataset]
    G --> H[Churn by Country]
    G --> I[Churn by Subscription Plan]
```

The Customer 360 dataset consolidates information from the five validated telecom datasets.

The verified baseline output contains:

- 1,000 customer records.
- 1,000 unique customer IDs.
- 20 columns.
- Zero missing customer IDs.
- Zero duplicate customer IDs.

Gold output datasets:

- customer_360
- churn_by_country
- churn_by_plan

The churn analysis provides descriptive analytics rather than a deployed machine learning prediction model.

## 8. Incremental Ingestion Architecture

The incremental ingestion module is an independent local simulation of Salesforce-style data extraction and target loading.

```mermaid
flowchart TD
    A[Initial Synthetic Customer Data] --> B[Initialize Salesforce Source]
    B --> C[Initialize Target Full Load]
    C --> D[Initialize Watermark]
    D --> E[Initialize Batch Control]

    B --> F[Simulate Source Changes]
    F --> G[Incremental Extraction]
    D --> G

    G --> H{Batch Validation}
    H -->|Invalid| X[Reject Batch]
    H -->|Valid| I[Target UPSERT]
    I --> J[Verify Loaded Records]
    J --> K[Register Successful Batch]
    K --> L[Advance Watermark]
    L --> M[Archive Processed Batch]
    L -.-> D
```

### Initialization

The initialization scripts create the simulated source, target, watermark and batch control files.

Existing initialized state is preserved.

### Incremental Extraction

The system_modstamp field identifies records modified after the last successful watermark.

Extraction condition:

`system_modstamp > last_successful_timestamp`

### Target Loading

The target loading module uses customer_id-based UPSERT logic.

Existing customer records are updated, while new customer records are inserted.

### Batch Registration

A deterministic batch identifier is generated using a hash of batch content.

Successful registration records extracted counts, loaded counts, execution status and the batch watermark.

### Watermark Advancement

The watermark advances only after successful batch registration and target record verification.

### Batch Archival

Processed incremental batches are preserved for traceability.

## 9. Incremental Runtime State

| Runtime File or Directory | Purpose |
|---|---|
| datasets/test_data/salesforce_customers.csv | Simulated Salesforce source |
| datasets/test_data/loaded_customers.csv | Simulated target |
| datasets/test_data/incremental_customers.csv | Current incremental batch |
| ingestion/watermark.json | Last successful extraction timestamp |
| ingestion/batch_control.csv | Batch execution history |
| datasets/test_data/batches/ | Successfully processed batches |
| datasets/test_data/failed_batches/ | Preserved failed batches |

Runtime state is generated during execution and excluded from Git version control.

## 10. Failure Recovery Architecture

```mermaid
flowchart TD
    A[Validated Incremental Batch] --> B[Controlled Failure Simulation]
    B --> C[Preserve Failed Batch]
    C --> D[Register FAILED Status]
    D --> E[Protect Target and Watermark]

    E --> F[Recovery Process]
    F --> G[Read Original Failed Batch]
    G --> H[Validate Batch Identity]
    H --> I[Execute Target UPSERT]
    I --> J{Target Reconciliation}

    J -->|Failed| X[Stop Recovery]
    J -->|Passed| K[Update Batch Status to SUCCESS]

    K --> L[Advance Watermark]
    L --> M[Archive Recovered Batch]
    M --> N[Verify No Remaining Changes]
```

The failure recovery module demonstrates controlled recovery without prematurely advancing the watermark.

The recovery process reuses the preserved failed batch and updates the existing batch control entry after successful loading and reconciliation.

Primary scripts:

- ingestion/simulate_failed_batch.py
- ingestion/recover_failed_batch.py
- ingestion/update_watermark.py
- ingestion/archive_processed_batch.py

This workflow simulates a target load failure locally. It does not represent a live Amazon Redshift connection failure.

## 11. AWS S3 Reliability Architecture

```mermaid
flowchart TD
    A[Local Pipeline Outputs] --> B{Output Layer}
    B -->|Bronze| C[Upload Raw Dataset]
    B -->|Silver| D[Replace CSV Snapshot]
    B -->|Gold| E[Replace CSV Snapshot]
    B -->|Quarantine| F[Retain Historical Files]

    C --> G[Amazon S3]
    D --> G
    E --> G
    F --> G

    G -.-> H[S3 Object Versioning]
```

The destination bucket is configured using the TELECOM_S3_BUCKET environment variable.

Silver and Gold synchronization removes obsolete matching Spark-generated CSV files.

Quarantine synchronization retains historical files.

S3 versioning was enabled in the development environment to protect previous object versions.

Snapshot replacement was verified through repeated pipeline execution. It does not provide atomic multi-file publication or concurrency control.

## 12. Data Quality and Monitoring Architecture

```mermaid
flowchart TD
    A[Data Quality Test Runner] --> B[Customer Quality Test]
    A --> C[Subscription Integrity Test]
    A --> D[Subscription Primary Key Test]
    A --> E[Billing Primary Key Test]
    A --> F[Usage Primary Key Test]
    A --> G[Support Primary Key Test]

    B --> H[CSV Test Report]
    C --> H
    D --> H
    E --> H
    F --> H
    G --> H

    H --> I[Streamlit Dashboard]
    I --> J[Test Status and Execution Metrics]
```

Master test runner:

`tests/data_quality/run_all_data_quality_tests.py`

Test execution report:

`monitoring/data_quality_test_report.csv`

Dashboard:

`monitoring/data_quality_dashboard.py`

The dashboard displays test counts, pass rates, execution durations, status distribution and historical execution information.

The dashboard refreshes every 30 seconds by reading the available report. It does not automatically trigger new tests.

## 13. Verified Architecture Results

| Validation | Observed Result |
|---|---|
| Bronze source records | 5,000 |
| Valid Silver records | 5,000 |
| Baseline quarantined records | 0 |
| Customer 360 records | 1,000 |
| Customer 360 columns | 20 |
| Churned customers | 516 |
| Synthetic churn rate | 51.60% |
| Automated data quality tests | 6 passed, 0 failed |
| Fresh incremental target records | 1,005 |
| Incrementally extracted records | 10 |
| Duplicate incremental target IDs | 0 |
| Record-level reconciliation | Passed after timestamp normalization |
| Failed batch recovery | Passed |
| Watermark replay verification | Passed |
| Existing state protection | Passed |
| Repeated S3 snapshot publication | Passed |

These results were obtained during development-scale testing using synthetic datasets.

## 14. Proposed Enterprise Production Architecture

```mermaid
flowchart TD
    A[Salesforce] --> B[SnapLogic Ingestion]
    B --> C[Amazon S3 Bronze]

    C --> D[AWS Glue PySpark]
    D --> E{Data Quality Validation}

    E -->|Valid Records| F[Amazon S3 Silver]
    E -->|Rejected Records| G[Amazon S3 Quarantine]

    F --> H[AWS Glue Customer 360]
    H --> I[Amazon S3 Gold]
    I --> J[Amazon Redshift]
    J --> K[Business Analytics]

    B -.-> L[Watermark and Batch Control]
    D -.-> M[Amazon CloudWatch]
    H -.-> M
    J -.-> M
```

### Proposed Technology Responsibilities

| Technology | Proposed Responsibility |
|---|---|
| Salesforce | Enterprise customer data source |
| SnapLogic | Source integration and incremental extraction |
| Amazon S3 | Centralized data lake |
| AWS Glue | Managed PySpark transformations |
| Amazon Redshift | Analytical data warehouse |
| Amazon CloudWatch | Operational monitoring and alerting |

This architecture is a future deployment design. Salesforce, SnapLogic, AWS Glue, Amazon Redshift and CloudWatch are not deployed as live integrations in the current portfolio implementation.

## 15. Architecture Design Decisions

| Design Decision | Purpose |
|---|---|
| Medallion architecture | Separate raw, validated and curated datasets |
| Local PySpark | Demonstrate Spark processing without managed cluster deployment |
| Amazon S3 | Demonstrate cloud data lake integration |
| Watermark-based extraction | Limit downstream processing to changed records |
| Deterministic batch IDs | Support repeatable batch identification |
| Customer ID-based UPSERT | Prevent duplicate target records during tested batch replay |
| Batch control | Maintain execution history |
| Quarantine layer | Isolate invalid records |
| S3 snapshot replacement | Prevent obsolete Silver and Gold CSV accumulation |
| Streamlit dashboard | Provide visibility into data quality test results |
| Environment variables | Separate deployment configuration from source code |

## 16. Security and Operational Considerations

- Keep AWS credentials outside version control.
- Use least-privilege IAM permissions.
- Use synthetic data in public demonstrations.
- Exclude generated runtime files and virtual environments from Git.
- Configure dedicated S3 destinations.
- Preserve failed batches for recovery.
- Review snapshot deletion behavior before execution.
- Monitor S3 storage costs and retained object versions.

## 17. Current Limitations and Future Improvements

The current implementation has the following limitations:

- Incremental ingestion and the main ETL pipeline operate independently.
- Salesforce extraction and target loading are simulated locally.
- The incremental extractor reads the source CSV before filtering.
- Runtime state management assumes sequential batch processing.
- Distributed transactions and concurrent execution are not implemented.
- Timestamp boundary and late-arriving data handling require further engineering.
- S3 snapshot publication is not atomic.
- Enterprise-scale performance has not been benchmarked.
- A complete fresh-clone installation has not been independently verified.

Future improvements include managed AWS Glue deployment, SnapLogic integration, Redshift loading, Parquet-based storage, workflow orchestration, transactional publication, CloudWatch monitoring and CI/CD.

## 18. Related Documentation

- [Project README](../README.md)
- [Project Execution Guide](project_execution_guide.md)

The execution guide provides detailed environment setup, pipeline execution, incremental ingestion, failure recovery, testing and troubleshooting instructions.