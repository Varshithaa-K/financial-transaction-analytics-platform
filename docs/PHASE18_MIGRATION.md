# Phase 18 — existing installation migration

This guide assumes your working Mac repository
`~/Projects/financial-transaction-analytics-platform` and current
Databricks catalog `financial_lakehouse` with the recorded 1,852,398 facts.

**Do not recreate your database, overwrite .env, delete data/, clear checkpoints,
drop Kafka offsets/slots, or rerun historical notebooks 01–06.**
The old historical/incremental/source changes are already applied.
No changes to live services were made while preparing this patch.

## 18.1 Apply the patch

Stop any active Airflow runs before changing the code. In VS Code terminal:
```bash
cd ~/Projects/financial-transaction-analytics-platform
git status --short
git switch -c phase-18-hardening
git apply --check ~/Downloads/finflow-phase18.patch
git apply ~/Downloads/finflow-phase18.patch
git status --short
git diff --stat
```
If the first check fails, stop and share the error. Do not use force or reset.
If git status shows unrelated modifications, commit/stash them intentionally
before applying. The patch is based on reviewed commit f5f0798.
Existing `.env` (actual credentials), raw files, cloud tables and dashboard
are not modified by git apply. Fresh-install bootstrap is added for independent
reproduction, not for running on your existing source.

## 18.2 Local configuration

Open the existing .env in VS Code. Add missing entries only:
```dotenv
DATABRICKS_HOST="https://YOUR-ACTUAL-WORKSPACE"
DATABRICKS_TOKEN="YOUR-EXISTING-TOKEN"
DATABRICKS_AUTH_TYPE=pat
FINFLOW_CDC_JOB_ID=YOUR-EXISTING-JOB-ID
FINFLOW_CATALOG=financial_lakehouse
FINFLOW_CONNECTOR_NAME=finflow-postgres-cdc
FINFLOW_CDC_MAX_EVENTS=500
```
If the first four already exist, leave them untouched. Keep PGHOST, PGPORT,
PGUSER, PGPASSWORD, CDC_PGPASSWORD, PG_DOCKER_NETWORK and your existing job ID.
No secret should be pasted in chat or committed to Git.
Check:
```bash
git check-ignore .env data/ .venv/ .venv-airflow/
source .venv/bin/activate
python -m unittest discover -s tests/unit -p test_watermark_commit.py -v
python -m unittest discover -s tests/unit -p test_cdc_processing.py -v
python -m compileall -q src databricks airflow scripts tests
```
The existing Airflow venv should continue working; don't reinstall working
packages unnecessarily. Test the SDK version without sending credentials:
```bash
source .venv-airflow/bin/activate
python -c 'from databricks.sdk.service.jobs import JobsAPI; import inspect; print("job_parameters" in inspect.signature(JobsAPI.run_now).parameters)'
```
Expected True. If missing, upgrade the SDK in the Airflow venv only.

## 18.3 Update the Databricks workspace (do not rerun historical pipeline)

Upload/import the revised Databricks files to your workspace folder. For 02,
03, 04, 05, 07 use the revised versions when running a fresh snapshot or a new
incremental batch. Those notebooks now accept catalog and snapshot_id widgets;
07 also accepts batch_id and optional demo expectations. The existing historical
snapshot and incremental batch are already committed; no reprocessing required.
06 is deliberately kept as the single-event SCD2 demonstration.
09 is now read-only validation of the original five-event scenario, not a job target.

**Important:** Update your existing job `finflow_cdc_processing`.
1. Jobs & Pipelines -> finflow_cdc_processing -> Tasks -> process_cdc.
2. Point the path to the imported **08_cdc_processing** notebook (not 09).
3. Keep serverless compute.
4. Job Settings -> Parameters: add `catalog=financial_lakehouse`,
   `batch_id` (leave an empty/default placeholder; Airflow supplies a real value),
   `max_events=500`. Job parameters are pushed to notebook tasks.
5. Set max concurrent runs to 1. Do not schedule a second competing job.
6. Save. Do not Run now without a valid outbox batch ID.

## 18.4 First migration run — original replay

Keep your existing PostgreSQL and Kafka services running. Do not run the new
source setup or registration scripts against your already configured connector.
Verify the existing connector:
```bash
curl -fsS --max-time 10 http://localhost:8083/connectors/finflow-postgres-cdc/status | python -m json.tool
```
Connector and task should both say RUNNING.

In the existing Airflow environment:
```bash
cd ~/Projects/financial-transaction-analytics-platform
source .venv-airflow/bin/activate
export AIRFLOW_HOME="$PWD/data/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
airflow dags list-import-errors
airflow dags test finflow_cdc_pipeline
```
Use the same AIRFLOW_HOME and existing API settings as the previous successful
test. Do not run the test concurrently with scheduler-driven execution.
If your Airflow build needs a logical date, add an ISO timestamp to the command.

The first Spark run uses the original raw and monitoring checkpoints and a
**new export_v2 checkpoint**. It will create an immutable outbox batch from
previously preserved raw history. If your current raw history contains exactly
the original five events, the cloud processor should seed five legacy success
records and skip all five (applied=0, already_applied=5). There may be more
events if you have written additional source data since the original demo.
Inspect counts, do not assume.
No data should be lost or re-created simply because the audit migrates.

Run the following read-only queries in Databricks SQL:
```sql
SELECT COUNT(*) AS transactions,
       COUNT(DISTINCT transaction_id) AS unique_transactions,
       SUM(amount) AS total_amount,
       SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) AS fraud_count
FROM financial_lakehouse.gold.fact_transactions;

SELECT status, COUNT(*) AS events
FROM financial_lakehouse.control.cdc_event_progress
GROUP BY status;
```
If no new source business changes were made, expect the original fact totals:
1,852,398 unique transactions; 129,785,760.26; 9,652 fraud.

A successful run does not by itself prove continuous delivery or all failure modes.
Run again with no source changes; no pending outbox batch should mean no Databricks job.
To force replay validation, use the same completed batch_id and catalog in a manual
Databricks job run after the Airflow run ends. It should skip all applied events
and preserve financial metrics. Do not delete any checkpoint to simulate replay.

## 18.5 Optional new CDC smoke test

This creates three genuine synthetic CDC events (insert, update, delete of a uniquely
generated temporary transaction). It changes raw/audit history but leaves no
surviving source transaction; run only if you want additional validation.
Use your source's existing compose location or psql connection. For example:
```bash
# From the current project; use the absolute compose file of your OLD PostgreSQL project.
docker compose -f /REPLACE/WITH/OLD/POSTGRES/COMPOSE.yaml exec -T postgres \
  psql -U finflow_user -d finflow < sql/03_cdc_smoke_test.sql
```
Save the printed smoke ID. Wait for the Debezium connector to publish the changes,
then run `airflow dags test finflow_cdc_pipeline` again.
The new batch may contain either all three events together or separate bounded
batches. Confirm the smoke ID has no rows in Silver or Gold, and progress has three
new SUCCESS events for that transaction. The aggregate fact metrics should remain
unchanged if no other source transactions were written.

Cardholder/merchant tests that permanently change attributes should be run against
an isolated test source/catalog, not against your final dashboard.

## 18.6 Commit and verify

Only after the checks:
```bash
git status --short
git diff --check
git add .env.example .gitignore .github airflow compose*.yaml databricks docs kafka sql scripts src tests requirements*.txt README.md PROJECT_PROGRESS.md
git diff --cached --stat
git commit -m "Harden FinFlow configuration CDC replay and reproducibility"
git push -u origin phase-18-hardening
```
Create a pull request to main, wait for **all tests** to turn green, review the diff,
then merge. Update docs/VALIDATION.md with actual results and complete Phase 18
in PROJECT_PROGRESS.md. If a runtime check fails, keep the branch and troubleshoot
that specific step; don't merge to main yet.

## Limitations intentionally retained

- Local development only, single broker, bounded Spark AvailableNow exports,
  single cloud writer; max 500 events by default. No production latency SLA.
- Late-arriving transaction timestamps supported through historical SCD2 lookup,
  provided the relevant dimension versions already exist. Retroactive or stale
  dimension changes and dimension deletes stop/quarantine for manual review.
- Merchant changes are Type 1. Cardholders use Type 2 tracked attributes.
- Each event is recorded after its target writes, but multiple Delta tables
  cannot be committed in one transaction; retry repairs partial events. Do not
  send additional writers to these targets while a batch is in progress.
- Use watermark extraction for insert-only pre-CDC batch demonstration. Do not
  run watermark and CDC writers over overlapping changes; CDC is authoritative
  after cutover. The timestamp cursor alone is not a commit-ordered PostgreSQL
  log and concurrent late commits can be missed. A production solution needs
  a coordinated snapshot/WAL position or overlapping extraction with reconciliation.
- Fresh install uses new local infrastructure and an empty catalog; the existing
  demonstration stays unchanged. Airflow scheduler issue on macOS is NOT proven
  resolved; use successful dags test evidence and only claim scheduled runs
  after you verify scheduler UI execution.
