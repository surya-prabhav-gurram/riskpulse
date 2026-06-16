"""
tests/test_integration_local.py
================================
Integration tests that run the REAL scoring path against the local Redis +
DynamoDB Local containers from docker-compose.yml. Unlike test_score_api.py
(which stubs redis/boto3), these exercise actual network calls to verify the
VelocityWriter <-> Redis and handler <-> DynamoDB wiring works end to end.

These tests SKIP cleanly (not fail) when the containers aren't reachable, so
they're safe to run anywhere:

    docker compose up -d
    python scripts/local_init.py
    pip install redis boto3
    python -m unittest lambda.tests.test_integration_local

or via pytest:

    pytest lambda/tests/test_integration_local.py -v
"""

import importlib.util
import json
import os
import sys
import time
import unittest

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_SCORE_DIR = os.path.join(_REPO_ROOT, "lambda", "score_api")
if _SCORE_DIR not in sys.path:
    sys.path.insert(0, _SCORE_DIR)

REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
DDB_ENDPOINT = os.environ.get("DDB_ENDPOINT", "http://localhost:8000")
RISK_FEATURES_TABLE = os.environ.get("RISK_FEATURES_TABLE", "riskpulse-risk-features")
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")

os.environ.setdefault("AWS_ACCESS_KEY_ID", "local")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "local")
os.environ.setdefault("EMIT_METRICS", "false")


def _redis_available():
    try:
        import redis
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, socket_connect_timeout=1)
        r.ping()
        return True
    except Exception:
        return False


def _dynamodb_available():
    try:
        import boto3
        ddb = boto3.client("dynamodb", region_name=AWS_REGION, endpoint_url=DDB_ENDPOINT)
        names = ddb.list_tables().get("TableNames", [])
        return RISK_FEATURES_TABLE in names
    except Exception:
        return False


_DEPS_OK = True
try:
    import redis  # noqa: F401
    import boto3  # noqa: F401
except ImportError:
    _DEPS_OK = False

_INFRA_OK = _DEPS_OK and _redis_available() and _dynamodb_available()
_SKIP_REASON = (
    "redis/boto3 not installed" if not _DEPS_OK else
    "local Redis + DynamoDB Local not reachable "
    "(run: docker compose up -d && python scripts/local_init.py)"
)


@unittest.skipUnless(_INFRA_OK, _SKIP_REASON)
class TestLocalIntegration(unittest.TestCase):
    """End-to-end scoring against real local Redis + DynamoDB Local."""

    @classmethod
    def setUpClass(cls):
        import boto3
        from velocity_writer import VelocityWriter

        # Load the score handler by explicit path (avoid handler.py name clashes).
        hp = os.path.join(_SCORE_DIR, "handler.py")
        spec = importlib.util.spec_from_file_location("rp_itest_score_handler", hp)
        cls.h = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.h)

        # Wire the handler to the local containers; disable CloudWatch entirely.
        cls.h.EMIT_METRICS = False
        cls.h._emit_decision_metric = lambda decision: None
        ddb = boto3.resource("dynamodb", region_name=AWS_REGION, endpoint_url=DDB_ENDPOINT)
        cls.table = ddb.Table(RISK_FEATURES_TABLE)
        cls.h._ddb_table = cls.table
        cls.writer = VelocityWriter([f"{REDIS_HOST}:{REDIS_PORT}"])
        cls.h.velocity_writer = cls.writer

    def _score(self, user_id, amount, device_id="dev-a"):
        event = {
            "rawPath": f"/score/{user_id}",
            "pathParameters": {"user_id": user_id},
            "queryStringParameters": {"amount": str(amount), "device_id": device_id},
        }
        resp = self.h.handler(event, None)
        self.assertIn("body", resp)
        return json.loads(resp["body"])

    def _unique_user(self, prefix):
        return f"itest-{prefix}-{int(time.time() * 1000)}"

    def test_clean_transaction_allows(self):
        user = self._unique_user("clean")
        self.table.put_item(Item={
            "user_id": user, "avg_txn_amount": "50.0",
            "typical_device_count": 1, "txn_count_30d": 100,
        })
        self.writer.write_transaction_event(user, 48.0, "dev-a")
        r = self._score(user, 48.0)
        self.assertEqual(r["decision"], "allow")
        self.assertEqual(r["score"], 0)

    def test_burst_blocks(self):
        user = self._unique_user("burst")
        self.table.put_item(Item={
            "user_id": user, "avg_txn_amount": "50.0",
            "typical_device_count": 1, "txn_count_30d": 100,
        })
        for i in range(14):
            self.writer.write_transaction_event(user, 900.0 + i * 30, f"dev-{i}")
        r = self._score(user, 2500.0, "dev-new")
        self.assertIn(r["decision"], ("review", "block"))
        self.assertGreaterEqual(r["score"], 30)

    def test_velocity_read_after_write_roundtrip(self):
        user = self._unique_user("rt")
        self.writer.write_transaction_event(user, 100.0, "dev-x")
        self.writer.write_transaction_event(user, 200.0, "dev-y")
        vel = self.writer.get_velocity(user)
        self.assertEqual(int(vel["txn_count_5m"]), 2)
        self.assertAlmostEqual(float(vel["txn_sum_5m"]), 300.0, places=2)
        self.assertEqual(int(vel["distinct_devices_24h"]), 2)

    def test_missing_baseline_tolerated(self):
        # A user with velocity but no baseline row should still score (defaults),
        # not error -- baselines are a tolerated cache miss.
        user = self._unique_user("nobaseline")
        self.writer.write_transaction_event(user, 40.0, "dev-a")
        r = self._score(user, 40.0)
        self.assertEqual(r["decision"], "allow")
        self.assertIn("baseline", r)


if __name__ == "__main__":
    unittest.main()
