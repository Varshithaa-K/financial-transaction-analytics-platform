# FinFlow — Financial Transaction Analytics Platform

An end-to-end financial data engineering portfolio project
demonstrating batch ingestion, change data capture, event
processing, dimensional modelling, incremental loading, data
quality, orchestration, and business intelligence.

## Run the project

- [Fresh installation guide](docs/FRESH_INSTALL.md)
- [Phase 18 migration guide](docs/PHASE18_MIGRATION.md)
- [Source-to-target mapping](docs/SOURCE_TO_TARGET.md)
- [Validation evidence and remaining checks](docs/VALIDATION.md)

Phase 18 adds parameterized historical/incremental notebooks, standalone source
bootstrap, bounded immutable CDC outbox batches, event-level progress and reusable
CDC target processing. Its live verification is pending; the figures below are
from the original validated demonstration.

## Architecture

```mermaid
flowchart TD
    A[Sparkov Credit Card Dataset] --> B[PostgreSQL]
    B --> C[Historical and Incremental Extraction]
    B --> D[Debezium CDC]
    D --> E[Apache Kafka]
    E --> F[Spark Structured Streaming]
    C --> G[Databricks Landing Volumes]
    F --> G
    G --> H[Bronze Delta Tables]
    H --> I[Silver Delta Tables]
    I --> J[Gold Dimensional Model]
    J --> K[Databricks SQL Warehouse]
    K --> L[Tableau Dashboard]
    M[Apache Airflow] -. Orchestrates CDC workflow .-> F
    M -. Upload and job execution .-> G
    N[GitHub Actions] -. Automated tests .-> F
```

## Technology Stack

| Component | Technology |
|---|---|
| Source database | PostgreSQL |
| Change data capture | Debezium |
| Event broker | Apache Kafka |
| Processing | PySpark, Spark SQL, Structured Streaming |
| Lakehouse | Databricks, Delta Lake |
| Data governance | Unity Catalog |
| Orchestration | Apache Airflow, Databricks Jobs |
| Infrastructure | Docker Compose |
| Continuous integration | GitHub Actions |
| Testing | Python unittest, PySpark |
| Visualization | Tableau |
| Version control | Git and GitHub |

## Dataset

The project uses the synthetic Sparkov Credit Card
Transactions dataset, supplemented with simulated incremental
and CDC events.

No real customer financial data is used. [Sparkov dataset download](https://www.kaggle.com/datasets/kartik2112/fraud-detection).

### Validated Data Metrics

| Metric | Historical baseline | After incremental and CDC tests |
|---|---:|---:|
| Transactions | 1,852,394 | 1,852,398 |
| Unique transaction IDs | 1,852,394 | 1,852,398 |
| Transaction value | 129,785,332.01 | 129,785,760.26 |
| Fraud transactions | 9,651 | 9,652 |

## Lakehouse Architecture

### Bronze

- Raw historical and incremental data ingestion.
- Source file metadata capture.
- CDC event persistence.

### Silver

- Schema standardization and data cleansing.
- Transaction deduplication.
- Data quality checks and quarantine handling.
- CDC event validation.

### Gold

- Financial transaction fact table.
- Cardholder, merchant, category and date dimensions.
- Surrogate key relationships.
- Slowly Changing Dimension Type 2.
- Incremental fact maintenance.
- Historical point-in-time dimension lookup.

## Dimensional Model

```mermaid
erDiagram
    DIM_CARDHOLDER ||--o{ FACT_TRANSACTIONS : cardholder_sk
    DIM_MERCHANT ||--o{ FACT_TRANSACTIONS : merchant_sk
    DIM_CATEGORY ||--o{ FACT_TRANSACTIONS : category_sk
    DIM_DATE ||--o{ FACT_TRANSACTIONS : date_key
```

Fact table grain: One row per financial transaction.

## Incremental Processing

- Composite ingestion watermark using ingestion timestamp
  and transaction ID.
- Incremental extraction from PostgreSQL.
- Delta MERGE-based transaction processing.
- Source-to-target reconciliation before watermark advancement.
- Late-arriving transaction demonstration.

## Change Data Capture

PostgreSQL logical replication captures database changes
through Debezium and publishes events to Kafka.

Spark Structured Streaming processes Kafka events using:

- Checkpoint-based recovery.
- Deterministic event identifiers.
- Watermark-based duplicate monitoring.
- Parquet-based transfer to Databricks; Phase 18 adds immutable outbox batches.

The CDC demonstration includes insert, update and delete
events, with replay validation.

## Slowly Changing Dimension Type 2

Cardholder attribute changes are tracked through:

- Business and surrogate keys.
- Attribute hashing.
- Effective start and end timestamps.
- Current-record indicator.
- Historical version preservation.
- Time-aware fact-to-dimension relationships.

## Data Quality and Reliability

- Duplicate transaction ID validation.
- Source-to-target row count reconciliation.
- Financial amount reconciliation.
- Fraud count validation.
- Dimension-to-fact relationship checks.
- CDC event validation.
- Idempotent replay tests.

## Orchestration

The Airflow DAG contains four dependent tasks:

1. Validate the Debezium connector.
2. Execute Spark Structured Streaming.
3. Upload CDC Parquet files to Databricks.
4. Trigger the Databricks CDC processing job.

The full DAG successfully completed a local end-to-end
Airflow test in approximately 141 seconds.

## Automated Testing and CI

GitHub Actions executes Python syntax validation and initially ran eight
Spark CDC unit tests covering event parsing, event identity,
duplicates, inserts, updates, deletes, invalid metadata,
and source metadata.

The updated CI definition also includes four watermark tests and ten pure CDC validation tests.
Tests run independently of Databricks credentials.

## Performance Optimization

Delta Lake table optimization was performed using OPTIMIZE.

Table metadata and financial reconciliation metrics were
compared before and after the optimization to validate
data integrity.

Spark execution plans were examined using EXPLAIN FORMATTED.

## Analytics Dashboard

Tableau connects directly to Databricks SQL and consumes
the Gold dimensional model.

The dashboard includes transaction KPIs, fraud KPIs,
monthly transaction and fraud trends, transaction volume
by category, and category-level fraud rates.

![FinFlow Dashboard](docs/images/FinFlow_Dashboard.png)

## Project Scope and Limitations

This is a personal portfolio implementation using local
Docker services and Databricks Free Edition.

- CDC processing was validated using controlled simulated
  database changes and bounded streaming runs.
- Normal Airflow scheduler-driven execution encountered
  local macOS issues; the complete DAG was validated
  through a successful local Airflow DAG test.
- The original replay notebook demonstrated specific test scenarios.
  Phase 18 separates original read-only validation from a bounded,
  single-writer reusable processor; live validation is pending.
  Late or unsupported dimension changes are quarantined for review.
  The watermark demonstration and CDC cutover must not overlap.
- GitHub Actions provides continuous integration and
  automated testing, not automated production deployment.

## Security

- Credentials are maintained in local environment files.
- Secrets and raw datasets are excluded from version control.
- The dashboard uses synthetic financial data.

## Author

Varshitha Konidena

Data Engineering Portfolio Project
