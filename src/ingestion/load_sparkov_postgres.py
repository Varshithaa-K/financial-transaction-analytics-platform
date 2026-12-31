"""One-time load for a NEW, empty source schema; no raw card numbers are stored."""
import argparse
import csv
import hashlib
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from src.ingestion.extract_postgres import get_connection


def token(value):
    value = value.strip()
    if not value:
        raise ValueError("Empty business key")
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def row_values(row, filename, number):
    merchant = row["merchant"].strip()
    amount = Decimal(row["amt"])
    if not amount.is_finite() or amount <= 0 or amount != amount.quantize(Decimal("0.01")):
        raise ValueError("Invalid monetary amount")
    if row["is_fraud"] not in ("0", "1"):
        raise ValueError("Invalid fraud flag")
    tx = row["trans_num"].strip()
    category = row["category"].strip().lower()
    if not tx or not merchant or not category:
        raise ValueError("Missing transaction, merchant, or category key")
    return (
        tx, token(row["cc_num"]), token(merchant), merchant, category,
        amount, row["is_fraud"] == "1",
        datetime.fromisoformat(row["trans_date_trans_time"]),
        row["city"].strip() or None, row["state"].strip().upper() or None,
        row["job"].strip() or None, filename, number
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("csv_files", nargs="+", type=Path)
    args = parser.parse_args()
    if len({p.name for p in args.csv_files}) != len(args.csv_files):
        raise ValueError("Duplicate input filenames")
    with get_connection() as conn:
        # Lock the source tables for the one-time load; no DELETE or TRUNCATE.
        conn.execute("LOCK TABLE sparkov_source.cardholders, sparkov_source.merchants, sparkov_source.transactions IN ACCESS EXCLUSIVE MODE")
        for table in ("transactions", "merchants", "cardholders"):
            if conn.execute(f"SELECT EXISTS (SELECT 1 FROM sparkov_source.{table})").fetchone()[0]:
                raise RuntimeError("Source is not empty. Refusing to reload or overwrite.")
        conn.execute("""
            CREATE TEMP TABLE sparkov_stage (
              transaction_id text PRIMARY KEY, card_token varchar(64),
              merchant_key varchar(64), merchant_name text, category text,
              amount numeric(18,2), is_fraud boolean, transaction_timestamp timestamp,
              city text, state text, occupation text, source_file text, source_row_number bigint
            ) ON COMMIT DROP
        """)
        n = 0
        with conn.cursor().copy("COPY sparkov_stage FROM STDIN") as copy:
            for path in args.csv_files:
                with path.open(newline="", encoding="utf-8-sig") as file:
                    for number, row in enumerate(csv.DictReader(file), 1):
                        try:
                            copy.write_row(row_values(row, path.name, number))
                        except Exception as exc:
                            raise ValueError(f"Invalid record in {path.name}, data row {number}") from exc
                        n += 1
        if not n:
            raise ValueError("No data rows")
        conn.execute("""
          INSERT INTO sparkov_source.cardholders
          (card_token, city, state, occupation, first_seen_at, last_seen_at, updated_at)
          SELECT DISTINCT ON (card_token) card_token, city, state, occupation,
            min(transaction_timestamp) OVER (PARTITION BY card_token),
            max(transaction_timestamp) OVER (PARTITION BY card_token), clock_timestamp()
          FROM sparkov_stage ORDER BY card_token, transaction_timestamp DESC, transaction_id DESC
        """)
        conn.execute("""
          INSERT INTO sparkov_source.merchants
          (merchant_key, merchant_name, first_seen_at, last_seen_at, updated_at)
          SELECT merchant_key, min(merchant_name), min(transaction_timestamp),
            max(transaction_timestamp), clock_timestamp()
          FROM sparkov_stage GROUP BY merchant_key
        """)
        conn.execute("""
          INSERT INTO sparkov_source.transactions
          (transaction_id, card_token, merchant_key, transaction_category, amount, is_fraud,
           transaction_timestamp, source_file, source_row_number, ingested_at)
          SELECT transaction_id, card_token, merchant_key, category, amount, is_fraud,
            transaction_timestamp, source_file, source_row_number, clock_timestamp()
          FROM sparkov_stage
        """)
        result = conn.execute("""
          SELECT count(*), count(DISTINCT transaction_id), sum(amount),
                 count(*) FILTER (WHERE is_fraud) FROM sparkov_source.transactions
        """).fetchone()
        expected = conn.execute("""
          SELECT count(*), count(DISTINCT transaction_id), sum(amount),
                 count(*) FILTER (WHERE is_fraud) FROM sparkov_stage
        """).fetchone()
        if result != expected or result[0] != n:
            raise RuntimeError("Source reconciliation failed; rolling back")
        print(f"Loaded rows={result[0]}, unique={result[1]}, amount={result[2]}, fraud={result[3]}")


if __name__ == "__main__":
    main()
