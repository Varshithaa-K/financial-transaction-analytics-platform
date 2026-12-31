"""Create the connector only if absent; never reset existing offsets."""
import json
import os
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env", interpolate=False)
name = os.getenv("FINFLOW_CONNECTOR_NAME", "finflow-postgres-cdc")
base = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083").rstrip("/")
config = json.loads((ROOT / "kafka/connectors/postgres-cdc.json").read_text())
config["database.user"] = os.getenv("CDC_PGUSER", "finflow_cdc")
config["database.dbname"] = os.getenv("PGDATABASE", "finflow")

try:
    with urlopen(f"{base}/connectors/{name}/status", timeout=15) as response:
        existing = json.load(response)
except HTTPError as exc:
    if exc.code != 404:
        raise
    req = Request(f"{base}/connectors", data=json.dumps({"name": name, "config": config}).encode(),
                  headers={"Content-Type": "application/json"}, method="POST")
    with urlopen(req, timeout=60) as response:
        print(f"Connector created (HTTP {response.status}); wait for RUNNING.")
else:
    print(f"Connector already exists: {existing['connector']['state']}; offsets preserved.")
