# Telecom Customer 360 and Churn Analysis

## 1. Project Overview

Telecom Customer 360 and Churn Analysis is a data engineering portfolio project designed to consolidate telecom customer information from multiple data sources into a centralized view.

The project processes customer, subscription, billing, usage, and support datasets to demonstrate data ingestion, transformation, data quality validation, cloud storage, and monitoring.

## 2. Business Objective

The primary objectives are:

- Consolidate customer information from multiple datasets.
- Build a structured data lake using Bronze, Silver, and Gold layers.
- Clean and transform raw data using PySpark.
- Identify invalid, duplicate, and incomplete records.
- Generate data quality reports.
- Monitor data quality test execution through a dashboard.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data engineering scripts |
| PySpark | Data transformation |
| AWS S3 | Cloud data lake storage |
| CSV / Parquet | Data storage formats |
| Streamlit | Data quality monitoring dashboard |
| Pandas | Dashboard reporting |
| Git / GitHub | Version control and project sharing |

**Planned production architecture:** Salesforce → SnapLogic → Amazon S3 → AWS Glue / PySpark → Amazon Redshift → CloudWatch.

Note: The production architecture is a design reference. The implemented project uses synthetic source data and local PySpark execution, with AWS S3 for storage.

## 4. Data Lake Architecture

### Bronze Layer
Stores raw source datasets with minimal modification.

### Silver Layer
Contains cleaned, validated, and transformed datasets.

### Gold Layer
Contains curated datasets prepared for downstream analytics.

### Quarantine Layer
Stores rejected records for investigation and correction.

## 5. Source Datasets

The project uses five telecom datasets:

- Customers
- Subscriptions
- Billing
- Usage
- Support

The source data is synthetic and created for project implementation and testing.

## 6. Data Quality Framework

The project includes an automated data quality testing framework.

It records:
- Test name
- Execution timestamp
- Test status
- Execution duration
- Return code

Test results are stored in:

`monitoring/data_quality_test_report.csv`

## 7. Monitoring Dashboard

A Streamlit dashboard provides:

- Total test executions
- Passed and failed test counts
- Pass percentage
- Test status distribution
- Average execution time by test
- Historical execution trend
- Execution history
- CSV report download

The dashboard automatically refreshes every 30 seconds and reloads the latest available test report.

## 8. Project Outcomes

This project demonstrates practical understanding of:

- Data lake architecture
- Bronze, Silver, and Gold data layers
- PySpark data processing
- Data validation and error handling
- Data quality monitoring
- AWS S3 integration
- Dashboard development

## 9. Implementation Scope

This is a local portfolio implementation with AWS S3 integration. SnapLogic, AWS Glue, Amazon Redshift, and CloudWatch are included in the proposed production architecture but are not represented as fully deployed services.

## 10. Future Enhancements

- Implement incremental data ingestion.
- Integrate a live Salesforce source.
- Deploy transformations using AWS Glue.
- Load curated data into Amazon Redshift.
- Configure CloudWatch monitoring and alerts.
- Develop churn analysis and customer analytics.
- Implement workflow orchestration.
