import importlib.util
import json
import unittest
from pathlib import Path
from decimal import Decimal

# Import pure validation helpers without a Databricks Spark session.
path = Path(__file__).resolve().parents[2] / "databricks/notebooks/08_cdc_processing.py"
spec = importlib.util.spec_from_file_location("cdc_processing", path)
cdc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cdc)


class CDCProcessingTests(unittest.TestCase):
    def event(self, table, op, key, record):
        return {
            "table_name": table, "op": op, "event_id": "a" * 64,
            "source_lsn": 1000, "transaction_order": 1, "event_time": "2026-01-01",
            "key_json": json.dumps({cdc.KEYS[table]: key}),
            "before_json": json.dumps(record) if op == "d" else None,
            "after_json": json.dumps(record) if op != "d" else None,
        }

    def transaction(self):
        return {"transaction_id": "t1", "card_token": "a", "merchant_key": "m",
                "transaction_category": " Grocery_POS ", "amount": "42.50",
                "is_fraud": False, "transaction_timestamp": 1546300800000000,
                "ingested_at": "2026-01-01T00:00:00Z", "source_file": "test", "source_row_number": 1}

    def test_insert_and_update_payload(self):
        for op in ("c", "u"):
            key, p = cdc.decode(self.event("transactions", op, "t1", self.transaction()))
            self.assertEqual(key, "t1")
            self.assertEqual(p["amount"], Decimal("42.50"))
            self.assertEqual(p["transaction_category"], "grocery_pos")

    def test_late_event_time_preserved(self):
        _, p = cdc.decode(self.event("transactions", "c", "t1", self.transaction()))
        self.assertEqual(p["transaction_timestamp"], "2019-01-01 00:00:00")
        self.assertEqual(p["ingested_at"], "2026-01-01T00:00:00+00:00")

    def test_delete(self):
        self.assertEqual(cdc.decode(self.event("transactions", "d", "t1", {"transaction_id": "t1"})), ("t1", {}))

    def test_invalid_transaction(self):
        for bad_amount in ("0", "-5", "NaN", "12.345"):
            with self.subTest(bad_amount=bad_amount), self.assertRaises(cdc.RejectedEvent):
                cdc.decode(self.event("transactions", "u", "t1", {**self.transaction(), "amount": bad_amount}))

    def test_key_mismatch(self):
        with self.assertRaises(cdc.RejectedEvent):
            cdc.decode(self.event("transactions", "c", "t2", self.transaction()))

    def test_malformed_metadata(self):
        event = self.event("transactions", "c", "t1", self.transaction())
        event["source_lsn"] = None
        with self.assertRaises(cdc.RejectedEvent):
            cdc.decode(event)

    def test_dimension_delete_is_explicitly_rejected(self):
        with self.assertRaisesRegex(cdc.RejectedEvent, "retention policy"):
            cdc.decode(self.event("merchants", "d", "m", {"merchant_key": "m"}))

    def test_ordering(self):
        cdc.check_order((1000, 2), (1000, 1))
        for incoming in ((999, 1), (1000, 1)):
            with self.assertRaises(cdc.RejectedEvent):
                cdc.check_order(incoming, (1000, 1))

    def test_scd_attribute_change_and_noop(self):
        old = {"city": "A", "state": "CA", "occupation": None}
        self.assertTrue(cdc.same_attributes(old, {**old, "updated_at": "2026-01-01"}))
        self.assertFalse(cdc.same_attributes(old, {**old, "city": "B"}))

    def test_merchant_update(self):
        data = {"merchant_key": "m", "merchant_name": "Merchant B", "first_seen_at": 1546300800000000,
                "last_seen_at": 1609459200000000, "updated_at": "2026-01-01T00:00:00Z"}
        _, payload = cdc.decode(self.event("merchants", "u", "m", data))
        self.assertEqual(payload["merchant_name"], "Merchant B")


if __name__ == "__main__":
    unittest.main()
