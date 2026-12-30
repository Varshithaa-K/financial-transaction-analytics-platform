import argparse
import hashlib
import json

from datetime import datetime, timezone
from pathlib import Path

from psycopg.rows import dict_row

from src.ingestion.extract_postgres import get_connection


PROJECT_ROOT = Path(__file__).resolve().parents[2]

OUTPUT_DIR = PROJECT_ROOT / "data" / "scd2_demo"


DEMO_STEPS = {
    1: {
        "event_name": "scd_demo_001",
        "city": "SCD_DEMO_CITY_A"
    },
    2: {
        "event_name": "scd_demo_002",
        "city": "SCD_DEMO_CITY_B"
    }
}


def serialize_value(value):

    if isinstance(value, datetime):

        return value.isoformat()

    return value


def simulate_change(step):

    config = DEMO_STEPS[step]

    event_name = config["event_name"]

    new_city = config["city"]

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    output_file = OUTPUT_DIR / f"{event_name}.json"

    if output_file.exists():

        print("Existing event file preserved.")
        print(f"File: {output_file}")

        return

    with get_connection() as conn:

        with conn.cursor(row_factory=dict_row) as cursor:

            cursor.execute("""
                SELECT
                    card_token,
                    city,
                    state,
                    occupation,
                    first_seen_at,
                    last_seen_at,
                    updated_at
                FROM sparkov_source.cardholders

                ORDER BY card_token

                LIMIT 1

                FOR UPDATE
            """)

            original = cursor.fetchone()

            if original is None:

                raise RuntimeError(
                    "No cardholder records found"
                )

            card_token = original["card_token"]

            old_city = original["city"]

            if old_city != new_city:

                cursor.execute("""
                    UPDATE sparkov_source.cardholders

                    SET
                        city = %s,
                        updated_at = clock_timestamp()

                    WHERE card_token = %s

                    RETURNING
                        card_token,
                        city,
                        state,
                        occupation,
                        first_seen_at,
                        last_seen_at,
                        updated_at

                """, (new_city, card_token))

                updated = cursor.fetchone()

            else:

                updated = original

    record = {
        key: serialize_value(value)
        for key, value in updated.items()
    }

    effective_at = (

        updated["updated_at"]

        .astimezone(timezone.utc)

        .replace(tzinfo=None)

        .isoformat()
    )

    event_key = (
        f"{card_token}|"
        f"{record['updated_at']}|"
        f"{new_city}"
    )

    event_id = hashlib.sha256(
        event_key.encode("utf-8")
    ).hexdigest()

    event = {

        "event_id": event_id,

        "event_name": event_name,

        "operation": "UPDATE",

        "event_effective_at": effective_at,

        "is_simulated": True,

        **record
    }

    temporary_file = output_file.with_suffix(".tmp")

    temporary_file.write_text(
        json.dumps(event, indent=4),
        encoding="utf-8"
    )

    temporary_file.replace(output_file)

    print("\nCustomer change generated successfully.")

    print(f"Card token: {card_token[:12]}...")

    print(f"Old city: {old_city}")

    print(f"New city: {new_city}")

    print(f"Effective timestamp: {effective_at}")

    print(f"Event file: {output_file}")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--step",
        type=int,
        choices=[1, 2],
        required=True
    )

    args = parser.parse_args()

    simulate_change(args.step)


if __name__ == "__main__":

    main()