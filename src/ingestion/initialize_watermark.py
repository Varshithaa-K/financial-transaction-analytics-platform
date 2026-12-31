import argparse
import re
import json

from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq


PROJECT_ROOT = Path(__file__).resolve().parents[2]


STATE_FILE = (

    PROJECT_ROOT
    / "data"
    / "state"
    / "transactions_watermark.json"

)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot-id", required=True)
    args = parser.parse_args()
    SNAPSHOT_ID = args.snapshot_id
    if not re.fullmatch(r"[0-9]{8}T[0-9]{6}Z_[0-9a-f]{8}", SNAPSHOT_ID):
        raise ValueError("Invalid snapshot ID")
    SOURCE_FILE = PROJECT_ROOT / "data" / "extracts" / SNAPSHOT_ID / "transactions.parquet"


    if STATE_FILE.exists():

        print("Existing committed watermark preserved.")

        print(STATE_FILE.read_text())

        return


    parquet_file = pq.ParquetFile(SOURCE_FILE)

    maximum_cursor = None


    for batch in parquet_file.iter_batches(

        batch_size=50_000,

        columns=[
            "ingested_at",
            "transaction_id"
        ]

    ):

        timestamps = batch.column(0).to_pylist()

        transaction_ids = batch.column(1).to_pylist()

        if not timestamps:
            continue

        batch_maximum = max(
            zip(timestamps, transaction_ids)
        )

        if (

            maximum_cursor is None

            or batch_maximum > maximum_cursor

        ):

            maximum_cursor = batch_maximum


    if maximum_cursor is None:
        raise ValueError("Cannot initialize the watermark from an empty snapshot")
    watermark_timestamp, watermark_id = maximum_cursor


    state = {

        "pipeline_name": "transactions",

        "watermark_ingested_at":
            watermark_timestamp.isoformat(),

        "watermark_transaction_id":
            watermark_id,

        "last_committed_batch_id":
            SNAPSHOT_ID,

        "updated_at":
            datetime.now(timezone.utc).isoformat()
    }


    STATE_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )


    temporary = STATE_FILE.with_suffix(".tmp")
    temporary.write_text(

        json.dumps(state, indent=4),

        encoding="utf-8"
    )


    temporary.replace(STATE_FILE)

    epoch = datetime(
        1970, 1, 1, tzinfo=timezone.utc
    )

    delta = watermark_timestamp - epoch

    epoch_us = (
        delta.days * 86400000000
        + delta.seconds * 1000000
        + delta.microseconds
    )


    print("Initial committed watermark created.")

    print(json.dumps(state, indent=4))

    print("Watermark epoch microseconds:", epoch_us)


if __name__ == "__main__":

    main()