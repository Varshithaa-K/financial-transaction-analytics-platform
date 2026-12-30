import json
import os

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(
    PROJECT_ROOT / ".env",
    override=True,
    interpolate=False
)

EXTRACT_ROOT = PROJECT_ROOT / "data" / "extracts"

BATCH_SIZE = 50_000

SOURCE_SCHEMA = "sparkov_source"


# --------------------------------------------------
# Explicit source schemas
# --------------------------------------------------

TABLE_SCHEMAS = {

    "cardholders": pa.schema([
        ("card_token", pa.string()),
        ("city", pa.string()),
        ("state", pa.string()),
        ("occupation", pa.string()),
        ("first_seen_at", pa.timestamp("us")),
        ("last_seen_at", pa.timestamp("us")),
        ("updated_at", pa.timestamp("us", tz="UTC"))
    ]),

    "merchants": pa.schema([
        ("merchant_key", pa.string()),
        ("merchant_name", pa.string()),
        ("first_seen_at", pa.timestamp("us")),
        ("last_seen_at", pa.timestamp("us")),
        ("updated_at", pa.timestamp("us", tz="UTC"))
    ]),

    "transactions": pa.schema([
        ("transaction_id", pa.string()),
        ("card_token", pa.string()),
        ("merchant_key", pa.string()),
        ("transaction_category", pa.string()),
        ("amount", pa.decimal128(18, 2)),
        ("is_fraud", pa.bool_()),
        ("transaction_timestamp", pa.timestamp("us")),
        ("source_file", pa.string()),
        ("source_row_number", pa.int64()),
        ("ingested_at", pa.timestamp("us", tz="UTC"))
    ])
}


# --------------------------------------------------
# Database connection
# --------------------------------------------------

def get_connection():

    password = os.getenv("PGPASSWORD")

    if not password:
        raise ValueError("PGPASSWORD is missing from .env")

    return psycopg.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5433")),
        dbname=os.getenv("PGDATABASE"),
        user=os.getenv("PGUSER"),
        password=password,
        connect_timeout=10,
        options="-c timezone=UTC"
    )


# --------------------------------------------------
# Source reconciliation metrics
# --------------------------------------------------

def get_source_metrics(conn):

    metrics = {}

    for table_name in TABLE_SCHEMAS:

        query = f"""
            SELECT COUNT(*)
            FROM {SOURCE_SCHEMA}.{table_name}
        """

        count = conn.execute(query).fetchone()[0]

        metrics[table_name] = {
            "row_count": count
        }

    transaction_metrics = conn.execute(f"""
        SELECT
            COUNT(DISTINCT transaction_id),
            SUM(amount),
            COUNT(*) FILTER (WHERE is_fraud)
        FROM {SOURCE_SCHEMA}.transactions
    """).fetchone()

    metrics["transactions"].update({
        "unique_transaction_ids": transaction_metrics[0],
        "total_amount": str(transaction_metrics[1]),
        "fraud_count": transaction_metrics[2]
    })

    return metrics


# --------------------------------------------------
# Extract PostgreSQL table into Parquet
# --------------------------------------------------

def extract_table(conn, table_name, output_dir):

    schema = TABLE_SCHEMAS[table_name]

    columns = ", ".join(schema.names)

    query = f"""
        SELECT {columns}
        FROM {SOURCE_SCHEMA}.{table_name}
    """

    output_file = output_dir / f"{table_name}.parquet"

    total_rows = 0
    batch_number = 0

    total_amount = Decimal("0.00")
    fraud_count = 0

    print(f"\nExtracting {table_name}...")

    with conn.cursor(name=f"extract_{table_name}") as cursor:

        cursor.execute(query)

        with pq.ParquetWriter(
            output_file,
            schema,
            compression="snappy"
        ) as writer:

            while True:

                rows = cursor.fetchmany(BATCH_SIZE)

                if not rows:
                    break

                records = [
                    dict(zip(schema.names, row))
                    for row in rows
                ]

                arrow_table = pa.Table.from_pylist(
                    records,
                    schema=schema
                )

                writer.write_table(arrow_table)

                if table_name == "transactions":

                    total_amount += sum(
                        record["amount"]
                        for record in records
                    )

                    fraud_count += sum(
                        record["is_fraud"] is True
                        for record in records
                    )

                total_rows += len(rows)
                batch_number += 1

                print(
                    f"Batch {batch_number}: "
                    f"{total_rows:,} records extracted"
                )

    parquet_metadata = pq.read_metadata(output_file)

    if parquet_metadata.num_rows != total_rows:

        raise ValueError(
            f"Parquet row count mismatch for {table_name}"
        )

    file_size_mb = round(
        output_file.stat().st_size / (1024 * 1024),
        2
    )

    result = {
        "file_name": output_file.name,
        "row_count": total_rows,
        "file_size_mb": file_size_mb
    }

    if table_name == "transactions":

        result.update({
            "total_amount": str(total_amount),
            "fraud_count": fraud_count
        })

    print(
        f"Completed: {table_name} | "
        f"{total_rows:,} rows | "
        f"{file_size_mb} MB"
    )

    return result


# --------------------------------------------------
# Validate source and extracted data
# --------------------------------------------------

def reconcile(source_metrics, extract_metrics):

    for table_name in TABLE_SCHEMAS:

        source_count = source_metrics[table_name]["row_count"]

        extracted_count = extract_metrics[table_name]["row_count"]

        if source_count != extracted_count:

            raise ValueError(
                f"Record count mismatch for {table_name}: "
                f"source={source_count}, "
                f"extracted={extracted_count}"
            )

    source_tx = source_metrics["transactions"]
    extracted_tx = extract_metrics["transactions"]

    if source_tx["unique_transaction_ids"] != source_tx["row_count"]:

        raise ValueError("Duplicate transaction IDs found in source")

    if Decimal(source_tx["total_amount"]) != Decimal(
        extracted_tx["total_amount"]
    ):
        raise ValueError("Transaction amount reconciliation failed")

    if source_tx["fraud_count"] != extracted_tx["fraud_count"]:

        raise ValueError("Fraud count reconciliation failed")

    print("\nAll reconciliation checks passed.")


# --------------------------------------------------
# Main extraction pipeline
# --------------------------------------------------

def main():

    snapshot_id = (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        + "_"
        + uuid4().hex[:8]
    )

    EXTRACT_ROOT.mkdir(
        parents=True,
        exist_ok=True
    )

    staging_dir = EXTRACT_ROOT / f".{snapshot_id}.inprogress"

    final_dir = EXTRACT_ROOT / snapshot_id

    staging_dir.mkdir()

    extract_metrics = {}

    print(f"Snapshot ID: {snapshot_id}")

    with get_connection() as conn:

        print("Connected to PostgreSQL successfully.")

        conn.execute("""
            SET TRANSACTION
            ISOLATION LEVEL REPEATABLE READ
            READ ONLY
        """)

        source_metrics = get_source_metrics(conn)

        for table_name in TABLE_SCHEMAS:

            extract_metrics[table_name] = extract_table(
                conn,
                table_name,
                staging_dir
            )

        reconcile(
            source_metrics,
            extract_metrics
        )

    manifest = {
        "snapshot_id": snapshot_id,
        "source_system": "postgresql",
        "source_schema": SOURCE_SCHEMA,
        "status": "SUCCESS",
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "source_metrics": source_metrics,
        "extract_metrics": extract_metrics
    }

    manifest_file = staging_dir / "manifest.json"

    manifest_file.write_text(
        json.dumps(manifest, indent=4),
        encoding="utf-8"
    )

    staging_dir.rename(final_dir)

    print("\nExtraction completed successfully.")
    print(f"Output directory: {final_dir}")
    print(f"Manifest file: {final_dir / 'manifest.json'}")


if __name__ == "__main__":
    main()