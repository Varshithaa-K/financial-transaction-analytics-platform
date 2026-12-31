# Validation and Testing Evidence

## 1. Historical and Incremental Data Reconciliation

Dataset: Sparkov Credit Card Transactions

| Metric | Historical Load | Incremental Load | CDC Demo |
|---|---:|---:|---:|
| Transactions | 1,852,394 | 1,852,397 | 1,852,398 |
| Unique Transaction IDs | 1,852,394 | 1,852,397 | 1,852,398 |
| Duplicate Transaction IDs | 0 | 0 | 0 |
| Transaction Value | 129,785,332.01 | 129,785,707.76 | 129,785,760.26 |
| Fraud Transactions | 9,651 | 9,652 | 9,652 |

These metrics represent the recorded demonstration runs.

## 2. Automated Testing

| Test Suite | Test Cases | Status |
|---|---:|---|
| Spark CDC Event Parsing | 8 | Included in CI |
| Watermark Management | 4 | Passed locally |
| CDC Processing and Validation | 10 | Passed locally |
| Total | 22 | CI successful |

Validation scenarios include:

- CDC event parsing
- Insert, update and delete payload handling
- Invalid transaction rejection
- Business key consistency
- Late-arriving transactions
- Event ordering
- SCD Type 2 attribute changes
- Watermark replay handling
- Stale cursor rejection
- Missing acknowledgement handling

Python compilation checks completed successfully.
Airflow DAG import validation reported no import errors.

## 3. End-to-End Airflow Execution

Validation date: 2026-12-31

| Metric | Result |
|---|---|
| DAG | finflow_cdc_pipeline |
| Run State | SUCCESS |
| Execution Duration | 90.87 seconds |
| Connector Validation | SUCCESS |
| Spark Streaming Task | SUCCESS |
| Databricks Upload | SUCCESS |
| Databricks Job | SUCCESS |

DAG Run ID:

manual__2026-12-31T13:54:49.573411+00:00

The successful run demonstrates orchestration across the
local CDC processing environment and Databricks.

Execution duration is an observed development-environment
measurement, not a production SLA or performance benchmark.

## 4. CDC Smoke Test

A controlled PostgreSQL transaction was used to generate
insert, update and delete events.

| Source Operation | Result |
|---|---|
| INSERT | 1 row |
| UPDATE | 1 row |
| DELETE | 1 row |
| Remaining Source Smoke Rows | 0 |

The source-side smoke test completed successfully.

## 5. Continuous Integration

- Platform: GitHub Actions
- Branch: main
- Hardened implementation: Pull Request #1
- Merge commit: 50b017d
- Workflow result: SUCCESS
- Workflow duration: 1 minute 11 seconds

[GitHub Actions Validation Run](https://github.com/Varshithaa-K/financial-transaction-analytics-platform/actions/runs/52978524320)

## 6. Business Intelligence Validation

The Tableau dashboard was created using the Gold-layer
dimensional model in Databricks.

Reporting includes:

- Total transaction count
- Total transaction value
- Fraud transaction count
- Fraud rate
- Monthly transaction trends
- Monthly fraud trends
- Category-level transaction and fraud analysis

[Dashboard Screenshot](images/FinFlow_Dashboard.png)

## 7. Validation Scope and Limitations

The implementation demonstrates batch ingestion,
incremental processing, dimensional modelling,
CDC processing, orchestration and automated testing
in a development environment.

Detailed post-hardening replay audit counts,
Databricks job identifiers and comparable optimization
benchmarks are not included in this record.

Production load testing, high availability, disaster
recovery and production SLA guarantees are outside
the current project scope.