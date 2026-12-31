# Reproduce the project in a fresh environment

Follow this only on a separate clean clone/machine and an empty catalog.
Do NOT perform these steps against the original completed portfolio setup.

1. Clone the repository, install Python 3.12 or 3.13 and Docker Desktop.
   Databricks personal/Free Edition with permission to create a catalog, managed
   volumes and jobs is required. Install Tableau if desired.
2. Create virtual environments and config:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   python -m pip install -r requirements.txt
   cp .env.example .env
   ```
   Set PG password, CDC password, network `finflow-source-network`, Databricks
   host/PAT and catalog (e.g. financial_lakehouse_dev). Keep .env private.
   The PostgreSQL service uses the configured database owner as local admin
   for bootstrap. For real deployments separate admin and application accounts.
   Compose image tags and dependency ranges are version-bounded, not lockfiles.
3. Download the synthetic [Sparkov dataset](https://www.kaggle.com/datasets/kartik2112/fraud-detection)
   under its dataset terms; extract fraudTrain.csv and fraudTest.csv to `data/raw/`.
   No real card numbers should ever be used with this loader.
4. Start PostgreSQL and load the empty source:
   ```bash
   docker compose -f compose.postgres.yaml up -d --wait
   python -m src.ingestion.load_sparkov_postgres data/raw/fraudTrain.csv data/raw/fraudTest.csv
   python -m src.ingestion.extract_postgres
   ```
   Note the actual snapshot_id printed by the extractor. Check its manifest inside
   data/extracts/<snapshot_id>. Full dataset should contain 1,852,394 rows and
   9,651 fraud transactions. Keep source writes paused until the CDC connector
   has been registered and is running (snapshot/cursor cutover).
5. Databricks: import 01_workspace_setup and run with your chosen catalog.
   Upload the entire local snapshot folder (3 Parquets and manifest.json) into
   /Volumes/<catalog>/landing/historical_files/<snapshot_id>/.
   Run notebooks 02 -> 03 -> 04 -> 05, setting catalog and snapshot_id widgets
   in each; check displayed reconciliations. Use a new catalog for a new baseline.
6. Optional incremental-only exercise before CDC cutover:
   ```bash
   python -m src.ingestion.initialize_watermark --snapshot-id ACTUAL_SNAPSHOT_ID
   ```
   Insert a small controlled source batch with known cardholder/merchant keys
   and unique transaction IDs while no connector is active.
   ```bash
   python -m src.ingestion.extract_incremental_transactions
   ```
   Upload the generated batch directory to
   /Volumes/<catalog>/landing/incremental_files/transactions/<batch_id>/.
   Run notebook 07 with catalog, snapshot_id, batch_id from manifest; keep
   validate_demo_expectations=false unless you have created matching test data.
   Download commit_ack.json to data/incremental/<batch_id>/ then execute
   `python -m src.ingestion.commit_watermark <batch_id>`.
   With no new inserts the extractor exits successfully without a batch.
   Notebook 06 and old simulation scripts are original single-scenario examples;
   they are not required for a new baseline.
7. Configure logical replication and start CDC **before allowing new source writes**:
   ```bash
   python scripts/configure_cdc.py
   docker compose -f compose.cdc.yaml up -d --wait
   python scripts/register_connector.py
   curl -fsS http://localhost:8083/connectors/finflow-postgres-cdc/status | python -m json.tool
   ```
   Wait for both connector and tasks to be RUNNING. Existing publication/offsets
   are preserved; never remove a slot to resolve an error.
8. Create a separate Airflow venv (choose the actual interpreter):
   ```bash
   python3 -m venv .venv-airflow
   source .venv-airflow/bin/activate
   PYTHON_VERSION=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
   python -m pip install -r requirements-airflow.txt --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.6/constraints-$PYTHON_VERSION.txt"
   ```
   If the constraints conflict with an SDK version, install constrained Airflow
   first, install compatible SDK/dotenv separately, run `pip check`, and record the
   resulting versions. Airflow 3.1.6 supports Python 3.10–3.13.
9. Import 08_cdc_processing into the chosen workspace. Create a notebook job named
   finflow_cdc_processing with max concurrent runs 1, task process_cdc, serverless
   if available. Configure job parameters catalog, batch_id, max_events. Set
   FINFLOW_CDC_JOB_ID in .env. Do not put token or job credentials in Git.
10. Run the smoke test in the fresh source:
    ```bash
    docker compose -f compose.postgres.yaml exec -T postgres \
      psql -U finflow_user -d finflow < sql/03_cdc_smoke_test.sql
    export AIRFLOW_HOME="$PWD/data/airflow"
    export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
    airflow standalone
    ```
    Use a separate terminal with the same venv and AIRFLOW_HOME; trigger a single
    DAG run through the UI if scheduler is healthy, or stop active runs and
    execute `airflow dags test finflow_cdc_pipeline`. See migration guide
    for checks. Verify source count/sum/fraud match Silver and Gold after the
    connector has caught up. Run 10_performance_optimization if desired.
11. Connect Tableau Desktop to Databricks SQL, choose Gold fact and four
    dimensions; configure relationships fact many -> dimension one on
    surrogate/date keys. Use transaction COUNTD, SUM(amount), fraud count
    and fraud count / transaction count. The committed image is the original
    screenshot; no personal credentials or workbook extracts are distributed.

For small controlled runs, one Kafka partition and one writer are deliberate
constraints. See PHASE18_MIGRATION.md for correctness and operational limitations.
