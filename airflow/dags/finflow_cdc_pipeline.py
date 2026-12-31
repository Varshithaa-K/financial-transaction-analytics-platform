import hashlib
import json
import os
import subprocess

from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.request import urlopen

from airflow.sdk import dag, task, get_current_context


ROOT = Path(__file__).resolve().parents[2]

LANDING_DIR = (
    "/Volumes/financial_lakehouse/"
    "landing/cdc_files/cdc_replay_001"
)


def get_databricks_client():

    from dotenv import load_dotenv
    from databricks.sdk import WorkspaceClient

    load_dotenv(
        dotenv_path=ROOT / ".env",
        override=True,
        interpolate=False
    )

    return WorkspaceClient(
        host=os.environ["DATABRICKS_HOST"],
        token=os.environ["DATABRICKS_TOKEN"],
        auth_type="pat"
    )


@dag(
    dag_id="finflow_cdc_pipeline",
    start_date=datetime(
        2026, 1, 1,
        tzinfo=timezone.utc
    ),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "finflow",
        "retries": 1,
        "retry_delay": timedelta(seconds=30)
    },
    tags=[
        "financial",
        "cdc",
        "kafka",
        "spark",
        "databricks"
    ]
)
def finflow_pipeline():

    @task
    def validate_connector():

        url = (
            "http://127.0.0.1:8083/connectors/"
            "finflow-postgres-cdc/status"
        )

        with urlopen(url, timeout=10) as response:
            status = json.load(response)

        if status["connector"]["state"] != "RUNNING":
            raise RuntimeError("Connector is not running.")

        if not status["tasks"] or not all(
            item["state"] == "RUNNING"
            for item in status["tasks"]
        ):
            raise RuntimeError("Connector task is unhealthy.")

        print("Debezium connector is healthy.")


    @task
    def run_spark_streaming():

        subprocess.run(
            [
                "docker", "compose",
                "-f", "compose.cdc.yaml",
                "-f", "compose.spark.yaml",
                "run", "--rm", "spark-stream"
            ],
            cwd=ROOT,
            check=True,
            timeout=900
        )

        files = list(
            (ROOT / "data/cdc/export")
            .glob("*.parquet")
        )

        if len(files) != 1:
            raise RuntimeError(
                "Expected exactly one exported Parquet file."
            )

        return str(files[0])


    @task
    def upload_to_databricks(file_path):

        w = get_databricks_client()

        w.files.create_directory(LANDING_DIR)

        target_path = f"{LANDING_DIR}/events.parquet"

        with open(file_path, "rb") as file:

            w.files.upload(
                target_path,
                file,
                overwrite=True
            )

        w.files.get_metadata(target_path)

        print(f"CDC file uploaded to {target_path}")


    @task(retries=0)
    def run_databricks_job():

        w = get_databricks_client()

        job_id = int(os.environ["FINFLOW_CDC_JOB_ID"])

        context = get_current_context()

        idempotency_token = hashlib.sha256(
            context["run_id"].encode()
        ).hexdigest()

        run = w.jobs.run_now(
            job_id=job_id,
            idempotency_token=idempotency_token
        ).result(
            timeout=timedelta(minutes=30)
        )

        result_state = getattr(
            run.state.result_state,
            "value",
            None
        )

        if result_state != "SUCCESS":

            raise RuntimeError(
                f"Databricks job failed: {result_state}"
            )

        print(f"Databricks run {run.run_id}: SUCCESS")


    health = validate_connector()

    exported_file = run_spark_streaming()

    upload = upload_to_databricks(exported_file)

    cloud_job = run_databricks_job()

    health >> exported_file >> upload >> cloud_job


finflow_pipeline()