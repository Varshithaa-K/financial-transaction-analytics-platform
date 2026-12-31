import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.streaming.stream_cdc import parse_events


class TestCDCParsing(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("FinflowCDCTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")

        def make_event(op, offset, order, before, after):
            payload = {
                "op": op,
                "source": {
                    "table": "transactions",
                    "lsn": 10001,
                    "txId": 501,
                    "ts_ms": 1767225600000
                },
                "transaction": {
                    "total_order": order
                },
                "before": before,
                "after": after
            }

            return (
                json.dumps({
                    "transaction_id": "test_txn_001"
                }).encode(),
                json.dumps(payload).encode(),
                "finflow.sparkov_source.transactions",
                0,
                offset,
                datetime.now(timezone.utc)
            )

        before = {
            "transaction_id": "test_txn_001",
            "amount": "100.00"
        }

        after = {
            "transaction_id": "test_txn_001",
            "amount": "150.00"
        }

        rows = [
            make_event("c", 0, 1, None, before),
            make_event("c", 1, 1, None, before),
            make_event("u", 2, 2, before, after),
            make_event("d", 3, 3, after, None),
            make_event("c", 4, None, None, before)
        ]

        raw = cls.spark.createDataFrame(
            rows,
            """
            key BINARY,
            value BINARY,
            topic STRING,
            partition INT,
            offset LONG,
            timestamp TIMESTAMP
            """
        )

        cls.results = {
            row.offset: row
            for row in parse_events(raw).collect()
        }

    def test_insert_event(self):
        event = self.results[0]

        self.assertEqual(event.op, "c")
        self.assertEqual(event.table_name, "transactions")
        self.assertIsNotNone(event.after_json)
        self.assertIsNone(event.before_json)

    def test_event_id_generation(self):
        event_id = self.results[0].event_id

        self.assertIsNotNone(event_id)
        self.assertEqual(len(event_id), 64)

    def test_duplicate_event_id(self):
        self.assertEqual(
            self.results[0].event_id,
            self.results[1].event_id
        )

    def test_update_event(self):
        event = self.results[2]

        self.assertEqual(event.op, "u")

        self.assertEqual(
            json.loads(event.before_json)["amount"],
            "100.00"
        )

        self.assertEqual(
            json.loads(event.after_json)["amount"],
            "150.00"
        )

    def test_delete_event(self):
        event = self.results[3]

        self.assertEqual(event.op, "d")
        self.assertIsNotNone(event.before_json)
        self.assertIsNone(event.after_json)

    def test_distinct_event_ids(self):
        self.assertNotEqual(
            self.results[0].event_id,
            self.results[2].event_id
        )

    def test_invalid_event(self):
        self.assertIsNone(
            self.results[4].event_id
        )

    def test_source_metadata(self):
        event = self.results[0]

        self.assertEqual(event.source_lsn, 10001)
        self.assertEqual(event.source_txid, 501)
        self.assertIsNotNone(event.event_time)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)