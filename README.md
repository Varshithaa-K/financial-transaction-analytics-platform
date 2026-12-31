# FinFlow — Financial Transaction Analytics Platform

[![CI](https://github.com/Varshithaa-K/financial-transaction-analytics-platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Varshithaa-K/financial-transaction-analytics-platform/actions/workflows/ci.yml)

An end-to-end financial data engineering platform combining batch
ingestion, event-driven change data capture (CDC), dimensional
modelling, and transaction analytics using Databricks, Apache Spark,
Kafka, and Delta Lake.

## Project Highlights

| Metric | Result |
|---|---:|
| Transactions processed | 1,852,398 |
| Duplicate transaction IDs | 0 |
| Total transaction value | 129,785,760.26 |
| Fraud transactions | 9,652 |
| Automated unit tests | 22 |
| Successful Airflow DAG execution | 90.87 seconds |

Metrics represent validated development-environment demonstration runs.

## Architecture

```mermaid
flowchart TD
    A[Sparkov Transaction Dataset] --> B[PostgreSQL]

    B --> C[Historical and Incremental Extraction]
    B --> D[Debezium CDC]

    D --> E[Apache Kafka]
    E --> F[Spark Structured Streaming]
    F --> G[Immutable Parquet Outbox]

    C --> H[Databricks Landing Volumes]
    G --> H

    H --> I[Bronze - Raw Data]
    I --> J[Silver - Validated Data]
    J --> K[Gold - Dimensional Model]

    K --> L[Databricks SQL Warehouse]
    L --> M[Tableau Dashboard]

    N[Apache Airflow] -. Orchestrates CDC .-> F
    N -. Uploads data .-> H
    N -. Triggers processing job .-> K
```

The platform supports two ingestion paths:

- **Batch:** Historical snapshots and watermark-based incremental
  extraction from PostgreSQL.
- **CDC:** PostgreSQL logical replication through Debezium, Kafka,
  and Spark Structured Streaming, with bounded Parquet batches
  transferred to Databricks.

Both paths feed the Delta Lake medallion architecture.

## Quick Start

Run the lightweight validation suite using Python 3.12 or 3.13.
No Databricks credentials, Docker services, Java, or dataset
downloads are required for these tests.

```bash
git clone https://github.com/Varshithaa-K/financial-transaction-analytics-platform.git
cd financial-transaction-analytics-platform
python3 -m unittest discover -s tests/unit -p 'test_watermark_commit.py' -v
python3 -m unittest discover -s tests/unit -p 'test_cdc_processing.py' -v
```

Expected results:

```text
Ran 4 tests
OK

Ran 10 tests
OK
```

These tests validate watermark management, CDC event handling,
event ordering, invalid record rejection, and replay safety.

For the complete environment, including PostgreSQL, Kafka,
Airflow, Spark, and Databricks, follow the
[Full Installation Guide](docs/FRESH_INSTALL.md).

## Technology Stack

| Layer | Technologies |
|---|---|
| Source | PostgreSQL |
| CDC and messaging | Debezium, Apache Kafka |
| Processing | PySpark, Spark SQL, Structured Streaming |
| Storage | Databricks, Delta Lake, Parquet |
| Governance | Unity Catalog |
| Orchestration | Apache Airflow, Databricks Jobs |
| Infrastructure | Docker Compose |
| Testing and CI | Python unittest, GitHub Actions |
| Visualization | Tableau |

## Core Engineering Features

- Historical and incremental data ingestion using composite
  watermarks and source-to-target reconciliation.
- Bronze, Silver, and Gold medallion architecture.
- Event-driven CDC processing supporting transaction inserts,
  updates, and deletes.
- Checkpointing, deterministic event identifiers, immutable
  outbox batches, and event-level progress tracking.
- Delta Lake MERGE operations for incremental fact maintenance.
- SCD Type 2 cardholder history with time-aware dimension lookups.
- Schema validation, deduplication, quarantine handling,
  and financial reconciliation.
- Airflow orchestration and automated GitHub Actions testing.
- Delta Lake optimization and Spark execution plan analysis.

## Dimensional Data Model

```mermaid
erDiagram
    DIM_CARDHOLDER ||--o{ FACT_TRANSACTIONS : cardholder_sk
    DIM_MERCHANT ||--o{ FACT_TRANSACTIONS : merchant_sk
    DIM_CATEGORY ||--o{ FACT_TRANSACTIONS : category_sk
    DIM_DATE ||--o{ FACT_TRANSACTIONS : date_key
```

**Fact table grain:** One row per financial transaction.

The Gold layer implements a star schema with surrogate keys,
business keys, dimensional relationships, historical attribute
tracking, and incremental fact loading.

The cardholder dimension implements SCD Type 2 to preserve
historical attribute versions.

## Analytics Dashboard

Tableau connects to Databricks SQL and consumes the Gold
dimensional model for transaction and fraud analytics.

![FinFlow Transaction and Fraud Dashboard](docs/images/FinFlow_Dashboard.png)

The dashboard provides transaction KPIs, fraud rates,
monthly trends, and category-level transaction analysis.

## Validation and Reliability

The project has been validated through:

- Historical and incremental transaction reconciliation.
- Automated watermark and CDC processing tests.
- Spark CDC event parsing tests.
- Successful GitHub Actions execution.
- Successful local end-to-end Airflow DAG execution.
- Controlled PostgreSQL insert, update, and delete smoke tests.

See [Validation Evidence](docs/VALIDATION.md) for recorded
results, execution details, and validation scope.

## Documentation

| Document | Description |
|---|---|
| [Installation Guide](docs/FRESH_INSTALL.md) | Complete environment setup |
| [Source-to-Target Mapping](docs/SOURCE_TO_TARGET.md) | Data mappings and transformation rules |
| [Validation Evidence](docs/VALIDATION.md) | Test results and reconciliation |
| [Development History](PROJECT_PROGRESS.md) | Implementation milestones |

## Dataset and Security

The platform uses the synthetic
[Sparkov Credit Card Transactions dataset](https://www.kaggle.com/datasets/kartik2112/fraud-detection),
supplemented with controlled incremental and CDC events.

Raw datasets, credentials, local state, and environment secrets
are excluded from version control. No real customer financial
data is used.

## Scope

This is a production-oriented portfolio implementation using
local Docker services and Databricks Free Edition.

CDC processing uses bounded streaming runs and a single-writer
processing model. The full DAG was validated locally using
Airflow DAG testing.

Production-scale load testing, high availability, continuous
scheduled operation, and production SLA guarantees are outside
the current scope.

GitHub Actions provides automated testing and continuous
integration, rather than production deployment.

## Author

**Varshitha Konidena**  
Data Engineer