import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.ingestion import commit_watermark as module


class WatermarkTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = Path(self.directory.name)
        self.state_file = root / "state.json"
        self.batch_id = "transactions_1234567890abcdef"
        self.batch = root / self.batch_id
        self.batch.mkdir()
        self.lower = {"ingested_at": "2026-01-01T00:00:00+00:00", "transaction_id": "a"}
        self.upper = {**self.lower, "transaction_id": "b"}
        self.state = {"pipeline_name": "transactions", "watermark_ingested_at": self.lower["ingested_at"],
                      "watermark_transaction_id": "a", "last_committed_batch_id": "initial"}
        self.manifest = {"status": "READY", "batch_id": self.batch_id, "pipeline_name": "transactions",
                         "lower_cursor": self.lower, "upper_cursor": self.upper,
                         "metrics": {"row_count": 1, "total_amount": "42.50", "fraud_count": 0}}
        self.ack = {**self.manifest, "status": "COMMITTED"}
        self.write(self.state_file, self.state)
        self.write(self.batch / "manifest.json", self.manifest)
        self.write(self.batch / "commit_ack.json", self.ack)
        self.addCleanup(patch.stopall)
        patch.object(module, "STATE_FILE", self.state_file).start()
        patch.object(module, "INCREMENTAL_DIR", root).start()

    @staticmethod
    def write(path, data):
        path.write_text(json.dumps(data))

    def commit(self):
        with contextlib.redirect_stdout(io.StringIO()):
            module.commit_watermark(self.batch_id)

    def test_equal_timestamp_tiebreaker_and_replay(self):
        self.commit()
        result = json.loads(self.state_file.read_text())
        self.assertEqual(result["watermark_transaction_id"], "b")
        self.commit()
        self.assertEqual(json.loads(self.state_file.read_text()), result)

    def test_bad_ack_rejected(self):
        self.write(self.batch / "commit_ack.json", {**self.ack, "metrics": {"row_count": 9}})
        with self.assertRaisesRegex(ValueError, "Acknowledgement mismatch"):
            self.commit()
        self.assertEqual(json.loads(self.state_file.read_text()), self.state)

    def test_missing_ack_leaves_watermark_unchanged(self):
        (self.batch / "commit_ack.json").unlink()
        with self.assertRaises(FileNotFoundError):
            self.commit()
        self.assertEqual(json.loads(self.state_file.read_text()), self.state)

    def test_stale_lower_cursor_rejected(self):
        state = {**self.state, "watermark_transaction_id": "z"}
        self.write(self.state_file, state)
        with self.assertRaisesRegex(ValueError, "lower cursor"):
            self.commit()
        self.assertEqual(json.loads(self.state_file.read_text()), state)


if __name__ == "__main__":
    unittest.main()
