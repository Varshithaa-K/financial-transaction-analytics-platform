import argparse
import json
import re

from datetime import datetime, timezone
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]

STATE_FILE = (
    PROJECT_ROOT
    / "data"
    / "state"
    / "transactions_watermark.json"
)

INCREMENTAL_DIR = (
    PROJECT_ROOT
    / "data"
    / "incremental"
)


def read_json(path):

    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def commit_watermark(batch_id):

    if not re.fullmatch(
        r"transactions_[0-9a-f]{16}",
        batch_id
    ):
        raise ValueError("Invalid batch ID.")

    batch_dir = INCREMENTAL_DIR / batch_id

    manifest = read_json(
        batch_dir / "manifest.json"
    )

    ack = read_json(
        batch_dir / "commit_ack.json"
    )

    state = read_json(STATE_FILE)

    if manifest["status"] != "READY":
        raise ValueError("Batch manifest is not READY.")

    if ack["status"] != "COMMITTED":
        raise ValueError("Batch not committed in Databricks.")

    if state["pipeline_name"] != "transactions":
        raise ValueError("Unexpected local pipeline name.")

    if (
        manifest["batch_id"] != batch_id
        or manifest["pipeline_name"] != "transactions"
    ):
        raise ValueError("Invalid manifest identity.")

    for field in [
        "batch_id",
        "pipeline_name",
        "lower_cursor",
        "upper_cursor",
        "metrics"
    ]:

        if manifest[field] != ack[field]:
            raise ValueError(
                f"Acknowledgement mismatch: {field}"
            )

    current_cursor = {
        "ingested_at": state["watermark_ingested_at"],
        "transaction_id": state["watermark_transaction_id"]
    }

    lower = manifest["lower_cursor"]
    upper = manifest["upper_cursor"]

    if (
        current_cursor == upper
        and state["last_committed_batch_id"] == batch_id
    ):
        print("Watermark already committed.")
        return

    if current_cursor != lower:
        raise ValueError(
            "Local watermark does not match batch lower cursor. "
            "Commit aborted."
        )

    lower_key = (
        datetime.fromisoformat(lower["ingested_at"]),
        lower["transaction_id"]
    )

    upper_key = (
        datetime.fromisoformat(upper["ingested_at"]),
        upper["transaction_id"]
    )

    if upper_key <= lower_key:
        raise ValueError("Invalid upper cursor.")

    new_state = {
        "pipeline_name": "transactions",
        "watermark_ingested_at": upper["ingested_at"],
        "watermark_transaction_id": upper["transaction_id"],
        "last_committed_batch_id": batch_id,
        "updated_at": datetime.now(timezone.utc).isoformat()
    }

    temporary_file = STATE_FILE.with_suffix(".json.tmp")

    with temporary_file.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(new_state, file, indent=4)

    temporary_file.replace(STATE_FILE)

    print("Local watermark committed successfully.")
    print(json.dumps(new_state, indent=4))


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("batch_id")

    args = parser.parse_args()

    commit_watermark(args.batch_id)


if __name__ == "__main__":
    main()