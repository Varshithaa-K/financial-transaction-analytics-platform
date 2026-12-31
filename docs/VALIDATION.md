# Validation record

## Original implementation (previously observed)

These are the recorded demonstration metrics, not a fresh run of Phase 18.

| Metric | Baseline | After incremental | After CDC |
|---|---:|---:|---:|
| Transactions | 1,852,394 | 1,852,397 | 1,852,398 |
| Distinct transaction IDs | 1,852,394 | 1,852,397 | 1,852,398 |
| Amount | 129,785,332.01 | 129,785,707.76 | 129,785,760.26 |
| Fraud count | 9,651 | 9,652 | 9,652 |

Original local Airflow DAG test: approximately 141 seconds.
The original GitHub Actions run on audited commit f5f0798 passed 8 parser tests.
The committed Tableau screenshot matches the recorded final figures.

## Phase 18 code verification

Locally validated: all Python files compile; Compose and workflow YAML parse;
14 pure Python tests passed (four watermark tests, ten CDC validation tests).
The existing 8 Spark tests are included in the revised CI; Spark/Delta,
Docker and Databricks service integration have **not** yet been run on
Phase 18. Run the migration and capture the results below.

## Post-migration evidence (fill only after running)

- GitHub Actions run URL and result:
- Databricks job run ID, original replay outcome:
- Airflow DAG run ID, state and run duration:
- New three-event smoke batch and original/final metrics:
- Replay no-op, new audit row count:
- Empty run (no cloud job):
- Delta OPTIMIZE file count before/after and storage before/after:
- Query plan and (optional) measured execution time with comparable cache conditions:

Do not claim runtime gains, real-time SLAs, production deployment, or full
end-to-end CI integration until actually measured and verified.
