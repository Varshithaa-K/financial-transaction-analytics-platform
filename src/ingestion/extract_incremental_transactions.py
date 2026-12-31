import hashlib
import json

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.extract_postgres import (
    get_connection,
    TABLE_SCHEMAS
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

STATE_FILE = (
    PROJECT_ROOT
    / "data"
    / "state"
    / "transactions_watermark.json"
)

OUTPUT_ROOT = (
    PROJECT_ROOT
    / "data"
    / "incremental"
)

BATCH_SIZE = 50_000

SCHEMA = TABLE_SCHEMAS["transactions"]


# --------------------------------------------------
# Read the last committed watermark
# --------------------------------------------------

def read_watermark():

    if not STATE_FILE.exists():

        raise FileNotFoundError(
            "Initialize the watermark before extraction."
        )

    state = json.loads(
        STATE_FILE.read_text()
    )

    return {

        "ingested_at":
            state["watermark_ingested_at"],

        "transaction_id":
            state["watermark_transaction_id"]

    }


# --------------------------------------------------
# Reuse a previously extracted uncommitted batch
# --------------------------------------------------

def find_pending_batch(lower_cursor):

    pending_batches = []

    for manifest_path in OUTPUT_ROOT.glob(
        "transactions_*/manifest.json"
    ):

        manifest = json.loads(
            manifest_path.read_text()
        )

        if (

            manifest["lower_cursor"]
            == lower_cursor

            and manifest["status"] == "READY"

        ):

            pending_batches.append(manifest_path)


    if len(pending_batches) > 1:

        raise RuntimeError(
            "More than one pending batch found. "
            "Resolve the pending batches before continuing."
        )


    return (

        pending_batches[0]

        if pending_batches

        else None

    )


# --------------------------------------------------
# Define the incremental extraction boundaries
# --------------------------------------------------

LOWER_BOUND = """
    (
        ingested_at,
        transaction_id COLLATE "C"
    )
    >
    (
        %s::timestamptz,
        %s::text COLLATE "C"
    )
"""


UPPER_BOUND = """
    (
        ingested_at,
        transaction_id COLLATE "C"
    )
    <=
    (
        %s::timestamptz,
        %s::text COLLATE "C"
    )
"""


def serialize_cursor(timestamp, transaction_id):

    return {

        "ingested_at":
            timestamp.astimezone(
                timezone.utc
            ).isoformat(),

        "transaction_id":
            transaction_id

    }


# --------------------------------------------------
# Main incremental extraction
# --------------------------------------------------

def main():

    OUTPUT_ROOT.mkdir(
        parents=True,
        exist_ok=True
    )

    lower_cursor = read_watermark()


    pending_batch = find_pending_batch(
        lower_cursor
    )

    if pending_batch:

        print(
            "Existing pending batch preserved."
        )

        print(pending_batch.read_text())

        return


    lower_params = (

        datetime.fromisoformat(
            lower_cursor["ingested_at"]
        ),

        lower_cursor["transaction_id"]

    )


    with get_connection() as conn:

        conn.execute("""

            SET TRANSACTION

            ISOLATION LEVEL REPEATABLE READ

            READ ONLY

        """)


        # Capture a fixed upper boundary

        upper_row = conn.execute(f"""

            SELECT

                ingested_at,

                transaction_id

            FROM sparkov_source.transactions

            WHERE {LOWER_BOUND}

            ORDER BY

                ingested_at DESC,

                transaction_id COLLATE "C" DESC

            LIMIT 1

        """, lower_params).fetchone()


        if upper_row is None:

            print("No new transactions to extract.")

            return


        upper_cursor = serialize_cursor(

            upper_row[0],

            upper_row[1]

        )


        batch_hash = hashlib.sha256(

            json.dumps(

                {
                    "lower": lower_cursor,
                    "upper": upper_cursor
                },

                sort_keys=True

            ).encode("utf-8")

        ).hexdigest()[:16]


        batch_id = f"transactions_{batch_hash}"


        final_dir = OUTPUT_ROOT / batch_id

        staging_dir = OUTPUT_ROOT / (
            f".{batch_id}.{uuid4().hex[:8]}.inprogress"
        )

        staging_dir.mkdir()


        query_params = (

            *lower_params,

            upper_row[0],

            upper_row[1]

        )


        bounded_where = f"""

            {LOWER_BOUND}

            AND

            {UPPER_BOUND}

        """


        print(f"Batch ID: {batch_id}")

        print("Lower cursor:", lower_cursor)

        print("Upper cursor:", upper_cursor)


        # Get source reconciliation metrics

        source_metrics = conn.execute(f"""

            SELECT

                COUNT(*),

                COUNT(DISTINCT transaction_id),

                SUM(amount),

                COUNT(*) FILTER (
                    WHERE is_fraud
                )

            FROM sparkov_source.transactions

            WHERE {bounded_where}

        """, query_params).fetchone()


        columns = ", ".join(SCHEMA.names)

        query = f"""

            SELECT {columns}

            FROM sparkov_source.transactions

            WHERE {bounded_where}

            ORDER BY

                ingested_at,

                transaction_id COLLATE "C"

        """


        total_rows = 0

        total_amount = Decimal("0.00")

        fraud_count = 0

        last_cursor = None


        output_file = (
            staging_dir / "transactions.parquet"
        )


        with conn.cursor(
            name="incremental_transaction_cursor"
        ) as cursor:

            cursor.execute(
                query,
                query_params
            )


            with pq.ParquetWriter(

                output_file,

                SCHEMA,

                compression="snappy"

            ) as writer:


                while True:


                    rows = cursor.fetchmany(
                        BATCH_SIZE
                    )


                    if not rows:

                        break


                    records = [

                        dict(zip(SCHEMA.names, row))

                        for row in rows

                    ]


                    table = pa.Table.from_pylist(

                        records,

                        schema=SCHEMA

                    )


                    writer.write_table(table)


                    total_rows += len(records)


                    total_amount += sum(

                        row["amount"]

                        for row in records

                    )


                    fraud_count += sum(

                        row["is_fraud"] is True

                        for row in records

                    )


                    last_record = records[-1]


                    last_cursor = serialize_cursor(

                        last_record["ingested_at"],

                        last_record["transaction_id"]

                    )


                    print(
                        f"Extracted {total_rows:,} transactions"
                    )


        # Validate extracted data against bounded source query

        assert total_rows == source_metrics[0]

        assert total_rows == source_metrics[1]

        assert total_amount == source_metrics[2]

        assert fraud_count == source_metrics[3]

        assert last_cursor == upper_cursor

        assert (
            pq.read_metadata(output_file).num_rows
            == total_rows
        )


    manifest = {

        "batch_id": batch_id,

        "pipeline_name": "transactions",

        "status": "READY",

        "lower_cursor": lower_cursor,

        "upper_cursor": upper_cursor,

        "metrics": {

            "row_count": total_rows,

            "total_amount": str(total_amount),

            "fraud_count": fraud_count

        },

        "created_at": datetime.now(
            timezone.utc
        ).isoformat()
    }


    (
        staging_dir / "manifest.json"
    ).write_text(

        json.dumps(manifest, indent=4),

        encoding="utf-8"
    )


    staging_dir.rename(final_dir)


    print("\nIncremental extraction completed.")

    print(json.dumps(manifest, indent=4))

    print(f"\nOutput directory: {final_dir}")

    print("Committed watermark remains unchanged.")


if __name__ == "__main__":

    main()