
# Telecom Customer 360 – Project Architecture

```mermaid
flowchart TD
    A[Source Datasets]
    A1[Customers]
    A2[Subscriptions]
    A3[Billing]
    A4[Usage]
    A5[Support]

    A --> A1
    A --> A2
    A --> A3
    A --> A4
    A --> A5

    B[Python Ingestion]
    C[AWS S3 Bronze Layer]
    D[PySpark Transformations]
    E[AWS S3 Silver Layer]
    F[Data Quality Validation]
    G[Quarantine Layer]
    H[AWS S3 Gold Layer]
    I[Data Quality CSV Report]
    J[Streamlit Monitoring Dashboard]
    K[Churn Analysis - Future Enhancement]

    A1 --> B
    A2 --> B
    A3 --> B
    A4 --> B
    A5 --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F -->|Valid records| H
    F -->|Invalid records| G
    F --> I
    I --> J
    H --> K
```
