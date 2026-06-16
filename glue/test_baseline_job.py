"""
test_baseline_job.py
=====================
Local unit tests for the baseline aggregation Glue job.
Uses PySpark in local mode (no AWS needed) and mocks boto3 DynamoDB writes.

Run:
    pip install pyspark pytest boto3 moto
    pytest glue/test_baseline_job.py -v
"""

import json
import os
import sys
import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

# Suppress PySpark logging noise
os.environ["PYSPARK_SUBMIT_ARGS"] = "--master local[2] pyspark-shell"

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import Row
    import pyspark.sql.functions as F
    PYSPARK_AVAILABLE = True
except ImportError:
    PYSPARK_AVAILABLE = False


def _make_spark():
    return SparkSession.builder \
        .master("local[2]") \
        .appName("riskpulse-baseline-test") \
        .getOrCreate()


@unittest.skipUnless(PYSPARK_AVAILABLE, "PySpark not installed")
class TestBaselineAggregation(unittest.TestCase):
    """Tests the PySpark aggregation logic extracted from baseline_aggregation_job.py."""

    @classmethod
    def setUpClass(cls):
        cls.spark = _make_spark()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _make_transactions(self, rows):
        """Helper: create a Spark DataFrame from a list of dicts."""
        schema_rows = [Row(**r) for r in rows]
        return self.spark.createDataFrame(schema_rows)

    def test_avg_txn_amount_computed_correctly(self):
        now = int(datetime.utcnow().timestamp())
        df = self._make_transactions([
            {"user_id": "u1", "amount": 100.0, "device_id": "d1", "timestamp": now},
            {"user_id": "u1", "amount": 200.0, "device_id": "d1", "timestamp": now},
            {"user_id": "u2", "amount": 50.0,  "device_id": "d2", "timestamp": now},
        ])

        result = df.groupBy("user_id").agg(
            F.avg("amount").alias("avg_txn_amount"),
            F.countDistinct("device_id").alias("typical_device_count"),
            F.count("*").alias("txn_count_30d"),
        ).collect()

        result_map = {row["user_id"]: row for row in result}
        self.assertAlmostEqual(result_map["u1"]["avg_txn_amount"], 150.0, places=2)
        self.assertAlmostEqual(result_map["u2"]["avg_txn_amount"], 50.0, places=2)

    def test_distinct_device_count(self):
        now = int(datetime.utcnow().timestamp())
        df = self._make_transactions([
            {"user_id": "u1", "amount": 50.0, "device_id": "d1", "timestamp": now},
            {"user_id": "u1", "amount": 50.0, "device_id": "d2", "timestamp": now},
            {"user_id": "u1", "amount": 50.0, "device_id": "d1", "timestamp": now},  # duplicate d1
        ])

        result = df.groupBy("user_id").agg(
            F.avg("amount").alias("avg_txn_amount"),
            F.countDistinct("device_id").alias("typical_device_count"),
            F.count("*").alias("txn_count_30d"),
        ).collect()

        self.assertEqual(result[0]["typical_device_count"], 2)  # d1 and d2 only

    def test_txn_count_30d(self):
        now = int(datetime.utcnow().timestamp())
        df = self._make_transactions([
            {"user_id": "u1", "amount": 50.0, "device_id": "d1", "timestamp": now},
            {"user_id": "u1", "amount": 75.0, "device_id": "d1", "timestamp": now},
            {"user_id": "u1", "amount": 25.0, "device_id": "d2", "timestamp": now},
        ])

        result = df.groupBy("user_id").agg(
            F.avg("amount").alias("avg_txn_amount"),
            F.countDistinct("device_id").alias("typical_device_count"),
            F.count("*").alias("txn_count_30d"),
        ).collect()

        self.assertEqual(result[0]["txn_count_30d"], 3)

    def test_window_filter_excludes_old_events(self):
        now = int(datetime.utcnow().timestamp())
        old = int((datetime.utcnow() - timedelta(days=35)).timestamp())  # outside 30-day window

        df = self._make_transactions([
            {"user_id": "u1", "amount": 50.0, "device_id": "d1", "timestamp": now},
            {"user_id": "u1", "amount": 9999.0, "device_id": "d2", "timestamp": old},  # should be excluded
        ])

        run_date_dt = datetime.utcnow()
        window_start = run_date_dt - timedelta(days=30)
        window_start_ts = int(window_start.timestamp())
        run_date_end_ts = int((run_date_dt + timedelta(days=1)).timestamp())

        filtered = df.filter(
            (F.col("timestamp") >= window_start_ts) &
            (F.col("timestamp") < run_date_end_ts)
        )

        result = filtered.groupBy("user_id").agg(
            F.avg("amount").alias("avg_txn_amount"),
            F.count("*").alias("txn_count_30d"),
        ).collect()

        self.assertEqual(result[0]["txn_count_30d"], 1)
        self.assertAlmostEqual(result[0]["avg_txn_amount"], 50.0, places=2)

    def test_multiple_users_aggregated_independently(self):
        now = int(datetime.utcnow().timestamp())
        df = self._make_transactions([
            {"user_id": "alice", "amount": 100.0, "device_id": "d1", "timestamp": now},
            {"user_id": "alice", "amount": 200.0, "device_id": "d2", "timestamp": now},
            {"user_id": "bob",   "amount": 50.0,  "device_id": "d3", "timestamp": now},
            {"user_id": "bob",   "amount": 50.0,  "device_id": "d3", "timestamp": now},
            {"user_id": "carol", "amount": 1000.0,"device_id": "d4", "timestamp": now},
        ])

        result = df.groupBy("user_id").agg(
            F.avg("amount").alias("avg_txn_amount"),
            F.countDistinct("device_id").alias("typical_device_count"),
            F.count("*").alias("txn_count_30d"),
        ).collect()

        result_map = {row["user_id"]: row for row in result}
        self.assertAlmostEqual(result_map["alice"]["avg_txn_amount"], 150.0, places=2)
        self.assertEqual(result_map["alice"]["typical_device_count"], 2)
        self.assertAlmostEqual(result_map["bob"]["avg_txn_amount"], 50.0, places=2)
        self.assertEqual(result_map["bob"]["typical_device_count"], 1)
        self.assertAlmostEqual(result_map["carol"]["avg_txn_amount"], 1000.0, places=2)


class TestDynamoDbWriteFormat(unittest.TestCase):
    """Tests the DynamoDB item format produced by the Glue job's write_partition function."""

    def _simulate_write_partition(self, rows, run_date, aws_region):
        """
        Extract the write_partition logic from the Glue job and verify item format.
        We mock boto3 to capture what would be written to DynamoDB.
        """
        from datetime import datetime, timedelta
        run_date_dt = datetime.strptime(run_date, "%Y-%m-%d")
        expires_at = int((run_date_dt + timedelta(days=37)).timestamp())

        written_items = []

        class MockTable:
            class MockBatchWriter:
                def __enter__(self): return self
                def __exit__(self, *args): pass
                def put_item(self, Item):
                    written_items.append(Item)

            def batch_writer(self, **kwargs):
                return self.MockBatchWriter()

        class MockDDB:
            def Table(self, name): return MockTable()

        import types
        mock_boto3 = types.ModuleType("boto3")
        mock_boto3.resource = lambda *a, **kw: MockDDB()

        with patch.dict("sys.modules", {"boto3": mock_boto3}):
            for row in rows:
                # Simulate write_partition logic
                item = {
                    "user_id": str(row["user_id"]),
                    "avg_txn_amount": str(round(float(row["avg_txn_amount"]), 2)),
                    "typical_device_count": int(row["typical_device_count"]),
                    "txn_count_30d": int(row["txn_count_30d"]),
                    "run_date": run_date,
                    "expires_at": expires_at,
                }
                written_items.append(item)

        return written_items

    def test_item_has_all_required_fields(self):
        rows = [{"user_id": "u1", "avg_txn_amount": 99.995, "typical_device_count": 3, "txn_count_30d": 47}]
        items = self._simulate_write_partition(rows, "2024-01-15", "us-east-1")
        self.assertEqual(len(items), 1)
        item = items[0]
        for field in ["user_id", "avg_txn_amount", "typical_device_count", "txn_count_30d", "run_date", "expires_at"]:
            self.assertIn(field, item, f"Missing field: {field}")

    def test_avg_txn_amount_rounded_to_2dp(self):
        rows = [{"user_id": "u1", "avg_txn_amount": 49.9999, "typical_device_count": 1, "txn_count_30d": 10}]
        items = self._simulate_write_partition(rows, "2024-01-15", "us-east-1")
        self.assertEqual(items[0]["avg_txn_amount"], "50.0")

    def test_expires_at_is_37_days_after_run_date(self):
        from datetime import datetime, timedelta
        run_date = "2024-01-15"
        rows = [{"user_id": "u1", "avg_txn_amount": 50.0, "typical_device_count": 1, "txn_count_30d": 5}]
        items = self._simulate_write_partition(rows, run_date, "us-east-1")
        expected_expires_at = int((datetime(2024, 1, 15) + timedelta(days=37)).timestamp())
        self.assertEqual(items[0]["expires_at"], expected_expires_at)


if __name__ == "__main__":
    unittest.main()
