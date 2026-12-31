"""Bounded CDC orchestration; immutable outbox batches and per-batch completion receipts."""
import hashlib
import json
import os
import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.request import urlopen

from airflow.sdk import dag, task, get_current_context

ROOT = Path(__file__).resolve().parents[2]
OUTBOX = ROOT / "data/cdc/outbox_v2"
BATCH_PATTERN = r"cdc_[0-9]{12}_[0-9a-f]{16}"


def load_config():
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env", override=False, interpolate=False)


def get_databricks_client():
    load_config()
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient(host=os.environ["DATABRICKS_HOST"], token=os.environ["DATABRICKS_TOKEN"], auth_type="pat")


def read_manifest(batch):
    info = json.loads((batch / "manifest.json").read_text())
    if not re.fullmatch(BATCH_PATTERN, batch.name) or info["batch_id"] != batch.name:
        raise ValueError("Invalid outbox batch identity")
    if not info["files"] or info["row_count"] <= 0:
        raise ValueError("Invalid outbox manifest")
    for f in info["files"]:
        if not re.fullmatch(r"part-[\w.-]+\.parquet", f["name"]):
            raise ValueError("Invalid Parquet filename")
        source = batch / f["name"]
        if source.stat().st_size != f["size_bytes"] or hashlib.sha256(source.read_bytes()).hexdigest() != f["sha256"]:
            raise ValueError("Outbox checksum mismatch")
    return info


@dag(dag_id="finflow_cdc_pipeline", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
     schedule=None, catchup=False, max_active_runs=1,
     default_args={"owner": "finflow", "retries": 1, "retry_delay": timedelta(seconds=30)},
     tags=["financial", "cdc", "kafka", "spark", "databricks"])
def finflow_pipeline():
    @task
    def validate_connector():
        load_config()
        base = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083").rstrip("/")
        name = os.getenv("FINFLOW_CONNECTOR_NAME", "finflow-postgres-cdc")
        with urlopen(f"{base}/connectors/{name}/status", timeout=10) as response:
            status = json.load(response)
        if status["connector"]["state"] != "RUNNING" or not status["tasks"] or not all(
            item["state"] == "RUNNING" for item in status["tasks"]
        ):
            raise RuntimeError("Connector is not healthy")

    @task
    def run_spark_streaming():
        subprocess.run(["docker", "compose", "-f", "compose.cdc.yaml", "-f", "compose.spark.yaml",
                        "run", "--rm", "spark-stream"], cwd=ROOT, check=True, timeout=900)
        return [p.parent.name for p in sorted(OUTBOX.glob("*/manifest.json"))
                if not (p.parent / "processed.json").exists()]

    @task
    def upload_to_databricks(batch_ids):
        if not batch_ids:
            print("No pending CDC batches")
            return []
        w = get_databricks_client()
        catalog = os.getenv("FINFLOW_CATALOG", "financial_lakehouse")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
            raise ValueError("Invalid catalog")
        for batch_id in batch_ids:
            if not re.fullmatch(BATCH_PATTERN, batch_id):
                raise ValueError("Invalid batch ID")
            batch = OUTBOX / batch_id
            manifest = read_manifest(batch)
            landing = f"/Volumes/{catalog}/landing/cdc_files/{batch_id}"
            w.files.create_directory(landing)
            for name in [f["name"] for f in manifest["files"]] + ["manifest.json"]:
                with (batch / name).open("rb") as file:
                    w.files.upload(f"{landing}/{name}", file, overwrite=True)
                # Bounded outbox files: read back and compare the uploaded bytes.
                response = w.files.download(f"{landing}/{name}")
                with response.contents as uploaded:
                    remote_hash = hashlib.sha256(uploaded.read()).hexdigest()
                if remote_hash != hashlib.sha256((batch / name).read_bytes()).hexdigest():
                    raise RuntimeError("Databricks landing checksum mismatch")
        return batch_ids

    @task(retries=0)
    def run_databricks_job(batch_ids):
        if not batch_ids:
            print("No Databricks job required")
            return
        w = get_databricks_client()
        job_id = int(os.environ["FINFLOW_CDC_JOB_ID"])
        catalog = os.getenv("FINFLOW_CATALOG", "financial_lakehouse")
        for batch_id in batch_ids:
            receipt = OUTBOX / batch_id / "processed.json"
            if receipt.exists():
                continue
            run_id = get_current_context()["run_id"]
            token = hashlib.sha256(f"{run_id}:{batch_id}".encode()).hexdigest()
            run = w.jobs.run_now(job_id=job_id, idempotency_token=token,
                                 job_parameters={"batch_id": batch_id, "catalog": catalog,
                                                 "max_events": os.getenv("FINFLOW_CDC_MAX_EVENTS", "500")}).result(
                                                     timeout=timedelta(minutes=30))
            if getattr(run.state.result_state, "value", None) != "SUCCESS":
                raise RuntimeError(f"Databricks run {run.run_id} failed")
            temp = receipt.with_suffix(".tmp")
            temp.write_text(json.dumps({"batch_id": batch_id, "run_id": run.run_id,
                                        "completed_at": datetime.now(timezone.utc).isoformat()}))
            temp.replace(receipt)

    health = validate_connector()
    exported = run_spark_streaming()
    uploaded = upload_to_databricks(exported)
    completed = run_databricks_job(uploaded)
    health >> exported


finflow_pipeline()
