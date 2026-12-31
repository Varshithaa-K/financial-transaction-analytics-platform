import json
import uuid

from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from psycopg.rows import dict_row

from src.ingestion.extract_postgres import get_connection


PROJECT_ROOT = Path(__file__).resolve().parents[2]

DEMO_DIR = PROJECT_ROOT / "data" / "scd2_demo"


def create_transaction_id(scenario):

    return uuid.uuid5(
        uuid.NAMESPACE_URL,
        f"finflow:incremental:batch001:{scenario}"
    ).hex


def main():

    first_change = json.loads(

        (
            DEMO_DIR / "scd_demo_001.json"
        ).read_text()

    )

    second_change = json.loads(

        (
            DEMO_DIR / "scd_demo_002.json"
        ).read_text()

    )


    card_token = first_change["card_token"]


    assert (

        card_token
        == second_change["card_token"]

    )


    first_effective = datetime.fromisoformat(

        first_change["event_effective_at"]

    )

    second_effective = datetime.fromisoformat(

        second_change["event_effective_at"]

    )


    assert second_effective > first_effective


    intermediate_timestamp = (

        first_effective

        + (
            second_effective - first_effective
        ) / 2

    )


    current_timestamp = (

        second_effective

        + timedelta(microseconds=1)

    )


    with get_connection() as conn:

        with conn.cursor(
            row_factory=dict_row
        ) as cursor:


            cursor.execute("""

                SELECT

                    merchant_key,

                    transaction_category,

                    transaction_timestamp

                FROM sparkov_source.transactions

                WHERE card_token = %s

                ORDER BY transaction_timestamp

                LIMIT 1

            """, (card_token,))


            reference = cursor.fetchone()

            if reference is None:

                raise RuntimeError(
                    "No historical reference transaction"
                )


            scenarios = [

                {

                    "name": "late_historical",

                    "timestamp":
                        reference["transaction_timestamp"],

                    "amount": Decimal("25.50"),

                    "fraud": False,

                    "expected_cardholder_sk": 1

                },

                {

                    "name": "first_customer_version",

                    "timestamp":
                        intermediate_timestamp,

                    "amount": Decimal("100.00"),

                    "fraud": False,

                    "expected_cardholder_sk": 1000

                },

                {

                    "name": "current_customer_version",

                    "timestamp":
                        current_timestamp,

                    "amount": Decimal("250.25"),

                    "fraud": True,

                    "expected_cardholder_sk": 1001

                }

            ]


            inserted_count = 0

            expected_transactions = []


            for row_number, scenario in enumerate(

                scenarios,

                start=1

            ):


                transaction_id = create_transaction_id(
                    scenario["name"]
                )


                cursor.execute("""

                    INSERT INTO sparkov_source.transactions (

                        transaction_id,

                        card_token,

                        merchant_key,

                        transaction_category,

                        amount,

                        is_fraud,

                        transaction_timestamp,

                        source_file,

                        source_row_number,

                        ingested_at

                    )

                    VALUES (

                        %s, %s, %s, %s, %s,

                        %s, %s, %s, %s,

                        CURRENT_TIMESTAMP

                    )

                    ON CONFLICT (transaction_id)

                    DO NOTHING

                """, (

                    transaction_id,

                    card_token,

                    reference["merchant_key"],

                    reference["transaction_category"],

                    scenario["amount"],

                    scenario["fraud"],

                    scenario["timestamp"],

                    "SIMULATED_INCREMENTAL_BATCH_001",

                    row_number

                ))


                inserted_count += cursor.rowcount


                cursor.execute("""

                    SELECT
                        card_token,
                        amount,
                        is_fraud,
                        transaction_timestamp

                    FROM sparkov_source.transactions

                    WHERE transaction_id = %s

                """, (transaction_id,))


                stored = cursor.fetchone()

                assert stored["card_token"] == card_token

                assert stored["amount"] == scenario["amount"]

                assert stored["is_fraud"] == scenario["fraud"]

                assert (
                    stored["transaction_timestamp"]
                    == scenario["timestamp"]
                )


                expected_transactions.append({

                    "transaction_id": transaction_id,

                    "scenario": scenario["name"],

                    "amount": str(scenario["amount"]),

                    "is_fraud": scenario["fraud"],

                    "transaction_timestamp":
                        scenario["timestamp"].isoformat(),

                    "expected_cardholder_sk":
                        scenario["expected_cardholder_sk"]

                })


    output_file = (

        PROJECT_ROOT

        / "data"

        / "state"

        / "incremental_test_expectations.json"

    )


    output_file.parent.mkdir(

        parents=True,

        exist_ok=True

    )


    output_file.write_text(

        json.dumps(expected_transactions, indent=4),

        encoding="utf-8"

    )


    print(f"New transactions inserted: {inserted_count}")

    print(
        json.dumps(
            expected_transactions,
            indent=4
        )
    )


if __name__ == "__main__":

    main()