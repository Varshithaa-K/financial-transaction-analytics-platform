# FinFlow — Validation and Testing Evidence

This document records the functional validation, data
reconciliation, automated testing, and execution results
of the FinFlow Financial Transaction Analytics Platform.

## 1. Historical and Incremental Data Reconciliation

Dataset: Sparkov Credit Card Transactions

| Metric | Historical Load | Incremental Load | CDC Demo |
|---|---:|---:|---:|
| Total Transactions | 1,852,394 | 1,852,397 | 1,852,398 |
| Unique Transaction IDs | 1,852,394 | 1,852,397 | 1,852,398 |
| Duplicate Transaction IDs | 0 | 0 | 0 |
| Transaction Value | 129,785,332.01 | 129,785,707.76 | 129,785,760.26 |
| Fraud Transactions | 9,651 | 9,652 | 9,652 |

These metrics represent recorded demonstration runs.

## 2. Data Quality Validation

The pipeline implements the following validation checks:

- Transaction ID uniqueness
- Source-to-target record count reconciliation
- Financial amount reconciliation
- Fraud transaction count reconciliation
- Schema and data type validation
- Fact-to-dimension relationship validation
- Invalid record quarantine
- CDC event metadata validation

## 3. Automated Unit Testing

| Test Suite | Test Cases | Result |
|---|---:|---|
| Spark CDC Event Parsing | 8 | Included in successful CI |
| Watermark Management | 4 | Passed locally |
| CDC Processing and Validation | 10 | Passed locally |
| Total | 22 | CI successful |

### Watermark Management

- Missing acknowledgement handling
- Invalid acknowledgement rejection
- Equal-timestamp tie-breaker and replay handling
- Stale lower cursor rejection

### CDC Processing

- Insert and update payload validation
- Delete operation handling
- Dimension delete rejection
- Invalid transaction rejection
- Business key mismatch detection
- Late-arriving event preservation
- Invalid metadata rejection
- Merchant attribute updates
- Event ordering
- SCD Type 2 attribute change and no-op handling

### Local Test Execution

```bash
python3 -m unittest discover -s tests/unit \
-p 'test_watermark_commit.py' -v

python3 -m unittest discover -s tests/unit \
-p 'test_cdc_processing.py' -v
```

Recorded result: All 14 lightweight unit tests passed.

Python compilation checks also completed successfully.

## 4. Airflow Orchestration Validation

Validation date: December 31, 2026

| Metric | Result |
|---|---|
| DAG Name | finflow_cdc_pipeline |
| Execution State | SUCCESS |
| Execution Duration | 90.87 seconds |
| Execution Mode | Local DAG testing |
| DAG Import Errors | None reported |

### Task Execution

| Task | Status |
|---|---|
| validate_connector | SUCCESS |
| run_spark_streaming | SUCCESS |
| upload_to_databricks | SUCCESS |
| run_databricks_job | SUCCESS |

### Execution Evidence

```text
DAG ID: finflow_cdc_pipeline

Run ID:
manual__2026-12-31T13:54:49.573411+00:00

Start Time: 2026-12-31 13:54:49 UTC
End Time: 2026-12-31 13:56:20 UTC

Duration: 90.86862 seconds
State: SUCCESS
```

The successful execution demonstrates orchestration across
the local CDC processing environment and Databricks.

The recorded duration is a development-environment measurement,
not a production performance benchmark or SLA.

## 5. CDC Smoke Test

A controlled PostgreSQL transaction was executed to generate
insert, update, and delete events.

| Source Operation | Result |
|---|---|
| INSERT | 1 row affected |
| UPDATE | 1 row affected |
| DELETE | 1 row affected |
| Remaining Smoke Test Records | 0 |

Recorded source output:

```text
BEGIN
INSERT 0 1
UPDATE 1
DELETE 1
COMMIT

remaining_smoke_rows
--------------------
0
```

The controlled source-side smoke test completed successfully.

## 6. Continuous Integration

| Metric | Result |
|---|---|
| CI Platform | GitHub Actions |
| Workflow | CI |
| Branch | main |
| Pull Request | #1 |
| Merge Commit | 50b017d |
| Workflow Result | SUCCESS |
| Execution Duration | 1 minute 11 seconds |

[View Successful GitHub Actions Run](https://github.com/Varshithaa-K/financial-transaction-analytics-platform/actions/runs/52978524320)

The CI workflow performs Python compilation checks and
automated unit testing independently of Databricks credentials.

## 7. Performance Optimization

The project demonstrates the following optimization techniques:

- Delta Lake OPTIMIZE
- Incremental processing instead of repeated full loads
- Bounded CDC batch processing
- Spark execution plan analysis
- Watermark-based source extraction

Financial reconciliation and table metadata checks were used
during the optimization demonstration.

No unmeasured performance improvement percentages are claimed.

## 8. Tableau Dashboard Validation

The Tableau dashboard consumes the Gold-layer dimensional
model using Databricks SQL.

Dashboard measures include:

- Total transactions
- Total transaction value
- Fraud transactions
- Fraud rate
- Monthly transaction trends
- Monthly fraud trends
- Transactions by category
- Fraud rate by category

![FinFlow Dashboard](images/FinFlow_Dashboard.png)

## 9. Validation Scope

The platform demonstrates historical ingestion, incremental
processing, dimensional modelling, CDC, orchestration,
automated testing, and analytics in a development environment.

The full Airflow DAG was successfully validated locally.
CDC processing uses bounded streaming execution and a
single-writer processing model.

Detailed post-hardening replay audit counts, Databricks job
identifiers, and comparable optimization benchmarks are
not included in this validation record.

Production-scale load testing, continuous scheduled operation,
high availability, disaster recovery, and production SLA
guarantees are outside the current validation scope.