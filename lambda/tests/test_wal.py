"""
tests/test_wal.py
=================
Tests for the streaming-path write-ahead log (wal.py) and its WAL-on-failure
integration with VelocityWriter.

Verifies:
  - the success path performs NO DynamoDB write (no added hot-path latency),
  - a failed Redis write records exactly one FAILED WAL entry AND re-raises
    (so the handler still reports batchItemFailures -> Kinesis redelivers),
  - a WAL that itself errors does not mask the original Redis failure,
  - the persisted item matches the shared Java schema (status/fields/keys).
"""

import os
import sys
import unittest
from unittest.mock import MagicMock

import logging
logging.disable(logging.CRITICAL)

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_LAMBDA_DIR = os.path.dirname(_TESTS_DIR)
sys.path.insert(0, os.path.join(_LAMBDA_DIR, "streaming"))

# Stub redis + boto3 so velocity_writer / wal import without the real packages.
sys.modules.setdefault("redis", MagicMock())
sys.modules.setdefault("redis.connection", MagicMock())
if "boto3" not in sys.modules:
    import types
    _b = types.ModuleType("boto3")
    _b.client = lambda *a, **k: MagicMock()
    _b.resource = lambda *a, **k: MagicMock()
    sys.modules["boto3"] = _b

from wal import WriteAheadLog, STATUS_FAILED


class TestWriteAheadLog(unittest.TestCase):

    def test_record_failed_write_persists_failed_item(self):
        ddb = MagicMock()
        wal = WriteAheadLog(table_name="riskpulse-wal-test", ddb_client=ddb)
        lsn = wal.record_failed_write(
            key="user:42:velocity",
            fields={"amount": 99.5, "device_id": "dev-a"},
            ttl_seconds=300,
            node_endpoint="node1:6379",
            reason="ConnectionError: shard down",
        )
        self.assertTrue(lsn)
        ddb.put_item.assert_called_once()
        kwargs = ddb.put_item.call_args.kwargs
        self.assertEqual(kwargs["TableName"], "riskpulse-wal-test")
        item = kwargs["Item"]
        self.assertEqual(item["status"]["S"], STATUS_FAILED)
        self.assertEqual(item["key"]["S"], "user:42:velocity")
        self.assertEqual(item["node_endpoint"]["S"], "node1:6379")
        for field in ["lsn", "key", "fields", "ttl_seconds", "node_endpoint",
                      "timestamp", "status", "retry_count", "expires_at"]:
            self.assertIn(field, item, f"missing WAL field: {field}")

    def test_lsns_are_unique(self):
        ddb = MagicMock()
        wal = WriteAheadLog(table_name="t", ddb_client=ddb)
        seen = {wal.record_failed_write("k", {}, 300, "n", "r") for _ in range(50)}
        self.assertEqual(len(seen), 50)

    def test_wal_write_failure_does_not_raise(self):
        ddb = MagicMock()
        ddb.put_item.side_effect = Exception("DynamoDB unavailable")
        wal = WriteAheadLog(table_name="t", ddb_client=ddb)
        wal.record_failed_write("k", {}, 300, "n", "r")  # must not raise


class TestVelocityWriterWalOnFailure(unittest.TestCase):

    def _writer(self, wal=None, fail=False):
        from velocity_writer import VelocityWriter
        w = VelocityWriter(["node1:6379"], wal=wal)
        pipe = MagicMock()
        if fail:
            pipe.execute.side_effect = ConnectionError("shard down")
        client = MagicMock()
        client.pipeline.return_value = pipe
        import velocity_writer as vw
        self._orig_redis = vw.Redis
        vw.Redis = lambda *a, **k: client
        return w, vw

    def tearDown(self):
        if hasattr(self, "_orig_redis"):
            import velocity_writer as vw
            vw.Redis = self._orig_redis

    def test_success_path_does_not_touch_wal(self):
        wal = MagicMock()
        w, _ = self._writer(wal=wal, fail=False)
        w.write_transaction_event("u1", 50.0, "dev-a")
        wal.record_failed_write.assert_not_called()

    def test_failure_records_wal_and_reraises(self):
        wal = MagicMock()
        w, _ = self._writer(wal=wal, fail=True)
        with self.assertRaises(ConnectionError):
            w.write_transaction_event("u1", 50.0, "dev-a")
        wal.record_failed_write.assert_called_once()
        kwargs = wal.record_failed_write.call_args.kwargs
        self.assertEqual(kwargs["key"], "user:u1:velocity")
        self.assertEqual(kwargs["node_endpoint"], "node1:6379")

    def test_failure_without_wal_still_reraises(self):
        w, _ = self._writer(wal=None, fail=True)
        with self.assertRaises(ConnectionError):
            w.write_transaction_event("u1", 50.0, "dev-a")


if __name__ == "__main__":
    unittest.main()
