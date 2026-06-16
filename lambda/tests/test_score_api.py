"""
tests/test_score_api.py
========================
Unit tests for the ingest, streaming, and score-API Lambda handlers plus the
scoring logic. Uses unittest.mock to patch Redis, DynamoDB, Kinesis, and
CloudWatch -- no live infrastructure needed.

Run:
    pip install pytest redis boto3
    pytest lambda/tests/           # from repo root
    # or, with no pytest installed:
    python -m unittest discover -s lambda/tests -p 'test_*.py'

MODULE LOADING:
  The three handlers are all named handler.py but live in separate Lambda
  package directories (ingest/, streaming/, score_api/). We load each by file
  path under a distinct module name so they don't collide in sys.modules, and
  we stub out redis/boto3 before loading so imports succeed without the real
  packages present.
"""

import base64
import importlib.util
import json
import os
import sys
import types
import unittest
from unittest.mock import MagicMock, patch

# ─── Stub redis + boto3 before importing handlers (no live deps needed) ───────
sys.modules.setdefault("redis", MagicMock())
sys.modules.setdefault("redis.connection", MagicMock())

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _load_handler(module_name, rel_path):
    """Load a handler.py by file path under a unique module name."""
    path = os.path.join(_REPO_ROOT, rel_path)
    pkg_dir = os.path.dirname(path)
    # Ensure sibling modules (e.g. velocity_writer) resolve.
    if pkg_dir not in sys.path:
        sys.path.insert(0, pkg_dir)
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


# boto3 is imported at module load time by score_api + streaming + ingest.
# Provide a stub so import succeeds; individual tests patch the client objects.
if "boto3" not in sys.modules:
    boto3_stub = types.ModuleType("boto3")
    boto3_stub.client = lambda *a, **k: MagicMock()
    boto3_stub.resource = lambda *a, **k: MagicMock()
    sys.modules["boto3"] = boto3_stub

score_api = _load_handler("rp_score_api_handler", "lambda/score_api/handler.py")
streaming = _load_handler("rp_streaming_handler", "lambda/streaming/handler.py")
ingest = _load_handler("rp_ingest_handler", "lambda/ingest/handler.py")


class TestScoring(unittest.TestCase):
    """Tests for the _compute_score and _decide functions in the score API."""

    def setUp(self):
        self.compute_score = score_api._compute_score
        self.decide = score_api._decide

    def test_clean_transaction_scores_low(self):
        score, reasons = self.compute_score(
            amount=49.99, txn_count_5m=2, txn_sum_5m=100.0,
            distinct_devices_24h=1, baseline_avg=55.0, baseline_devices=1,
        )
        self.assertLess(score, 30)
        self.assertEqual(reasons, [])

    def test_high_velocity_raises_score(self):
        score, reasons = self.compute_score(
            amount=49.99, txn_count_5m=15, txn_sum_5m=750.0,
            distinct_devices_24h=1, baseline_avg=55.0, baseline_devices=1,
        )
        self.assertGreaterEqual(score, 35)
        self.assertIn("high_txn_velocity", reasons)

    def test_amount_far_above_baseline_raises_score(self):
        score, reasons = self.compute_score(
            amount=500.0, txn_count_5m=1, txn_sum_5m=500.0,
            distinct_devices_24h=1, baseline_avg=50.0, baseline_devices=1,
        )
        self.assertIn("amount_far_above_baseline", reasons)
        self.assertGreaterEqual(score, 30)

    def test_device_fanout_raises_score(self):
        score, reasons = self.compute_score(
            amount=50.0, txn_count_5m=2, txn_sum_5m=100.0,
            distinct_devices_24h=12, baseline_avg=50.0, baseline_devices=1,
        )
        self.assertIn("unusual_device_fanout", reasons)
        self.assertGreaterEqual(score, 25)

    def test_score_capped_at_100(self):
        score, _ = self.compute_score(
            amount=10000.0, txn_count_5m=20, txn_sum_5m=50000.0,
            distinct_devices_24h=20, baseline_avg=50.0, baseline_devices=1,
        )
        self.assertEqual(score, 100)

    def test_decide_allow(self):
        self.assertEqual(self.decide(0), "allow")
        self.assertEqual(self.decide(29), "allow")

    def test_decide_review(self):
        self.assertEqual(self.decide(30), "review")
        self.assertEqual(self.decide(69), "review")

    def test_decide_block(self):
        self.assertEqual(self.decide(70), "block")
        self.assertEqual(self.decide(100), "block")


class TestScoreApiHandler(unittest.TestCase):
    """Tests for the score API Lambda handler function."""

    def _make_event(self, user_id="123", amount="49.99", device_id="device-abc"):
        return {
            "rawPath": f"/score/{user_id}",
            "pathParameters": {"user_id": user_id},
            "queryStringParameters": {"amount": amount, "device_id": device_id},
        }

    def test_missing_user_id_returns_400(self):
        event = {"rawPath": "/score/", "pathParameters": {}, "queryStringParameters": {"amount": "50"}}
        with patch.object(score_api, "_get_velocity_writer"), \
             patch.object(score_api, "_emit_decision_metric"):
            resp = score_api.handler(event, None)
        self.assertEqual(resp["statusCode"], 400)
        self.assertIn("user_id", json.loads(resp["body"])["error"])

    def test_invalid_amount_returns_400(self):
        event = self._make_event(amount="notanumber")
        with patch.object(score_api, "_get_velocity_writer"), \
             patch.object(score_api, "_emit_decision_metric"):
            resp = score_api.handler(event, None)
        self.assertEqual(resp["statusCode"], 400)

    def test_velocity_unavailable_returns_review(self):
        mock_writer = MagicMock()
        mock_writer.get_velocity.side_effect = ConnectionError("shard down")
        event = self._make_event()
        with patch.object(score_api, "_get_velocity_writer", return_value=mock_writer), \
             patch.object(score_api, "_read_baseline", return_value={}), \
             patch.object(score_api, "_emit_decision_metric"):
            resp = score_api.handler(event, None)

        self.assertEqual(resp["statusCode"], 200)
        body = json.loads(resp["body"])
        self.assertEqual(body["decision"], "review")
        self.assertEqual(body["reason"], "velocity_unavailable")
        self.assertIsNone(body["score"])

    def test_successful_low_risk_score(self):
        mock_writer = MagicMock()
        mock_writer.get_velocity.return_value = {
            "txn_count_5m": "2", "txn_sum_5m": "100.0", "distinct_devices_24h": "1",
        }
        event = self._make_event(amount="49.99")
        with patch.object(score_api, "_get_velocity_writer", return_value=mock_writer), \
             patch.object(score_api, "_read_baseline",
                          return_value={"avg_txn_amount": "55.0", "typical_device_count": "1"}), \
             patch.object(score_api, "_emit_decision_metric"):
            resp = score_api.handler(event, None)

        self.assertEqual(resp["statusCode"], 200)
        body = json.loads(resp["body"])
        self.assertEqual(body["decision"], "allow")
        self.assertIsNotNone(body["score"])
        self.assertLess(body["score"], 30)

    def test_successful_high_risk_score(self):
        mock_writer = MagicMock()
        mock_writer.get_velocity.return_value = {
            "txn_count_5m": "20", "txn_sum_5m": "5000.0", "distinct_devices_24h": "15",
        }
        event = self._make_event(amount="2000.0")
        with patch.object(score_api, "_get_velocity_writer", return_value=mock_writer), \
             patch.object(score_api, "_read_baseline",
                          return_value={"avg_txn_amount": "50.0", "typical_device_count": "1"}), \
             patch.object(score_api, "_emit_decision_metric"):
            resp = score_api.handler(event, None)

        self.assertEqual(resp["statusCode"], 200)
        body = json.loads(resp["body"])
        self.assertEqual(body["decision"], "block")
        self.assertGreaterEqual(body["score"], 70)

    def test_health_route_reports_shard_status(self):
        mock_writer = MagicMock()
        mock_writer.health_check.return_value = {"shard-1:6379": True, "shard-2:6379": True}
        event = {"rawPath": "/health", "routeKey": "GET /health"}
        with patch.object(score_api, "_get_velocity_writer", return_value=mock_writer):
            resp = score_api.handler(event, None)
        self.assertEqual(resp["statusCode"], 200)
        body = json.loads(resp["body"])
        self.assertEqual(body["status"], "healthy")

    def test_health_route_degraded_when_shard_down(self):
        mock_writer = MagicMock()
        mock_writer.health_check.return_value = {"shard-1:6379": True, "shard-2:6379": False}
        event = {"rawPath": "/health", "routeKey": "GET /health"}
        with patch.object(score_api, "_get_velocity_writer", return_value=mock_writer):
            resp = score_api.handler(event, None)
        self.assertEqual(resp["statusCode"], 503)
        self.assertEqual(json.loads(resp["body"])["status"], "degraded")


class TestIngestHandler(unittest.TestCase):
    """Tests for the ingest Lambda handler."""

    def _make_event(self, body):
        return {"body": json.dumps(body)}

    def test_missing_required_fields_returns_400(self):
        for missing in ["user_id", "amount", "device_id"]:
            body = {"user_id": "123", "amount": 50.0, "device_id": "dev-1"}
            body.pop(missing)
            with patch.object(ingest, "kinesis"):
                resp = ingest.handler(self._make_event(body), None)
            self.assertEqual(resp["statusCode"], 400)
            self.assertIn("Missing", json.loads(resp["body"])["error"])

    def test_invalid_json_returns_400(self):
        with patch.object(ingest, "kinesis"):
            resp = ingest.handler({"body": "not-json"}, None)
        self.assertEqual(resp["statusCode"], 400)

    def test_valid_event_puts_to_kinesis(self):
        mock_kinesis = MagicMock()
        mock_kinesis.put_record.return_value = {
            "SequenceNumber": "123456", "ShardId": "shardId-000000000000",
        }
        with patch.object(ingest, "kinesis", mock_kinesis):
            resp = ingest.handler(self._make_event({
                "user_id": "user-42", "amount": 199.99,
                "device_id": "device-xyz", "merchant_id": "merchant-1",
            }), None)

        self.assertEqual(resp["statusCode"], 202)
        body = json.loads(resp["body"])
        self.assertEqual(body["status"], "queued")
        self.assertEqual(body["sequence_number"], "123456")
        put_call = mock_kinesis.put_record.call_args
        self.assertEqual(put_call.kwargs["PartitionKey"], "user-42")

    def test_kinesis_failure_returns_500(self):
        mock_kinesis = MagicMock()
        mock_kinesis.put_record.side_effect = Exception("Kinesis throttled")
        with patch.object(ingest, "kinesis", mock_kinesis):
            resp = ingest.handler(self._make_event({
                "user_id": "123", "amount": 50.0, "device_id": "dev-1"
            }), None)
        self.assertEqual(resp["statusCode"], 500)


class TestStreamingHandler(unittest.TestCase):
    """Tests for the Kinesis streaming consumer Lambda handler."""

    def _make_kinesis_record(self, user_id, amount, device_id, sequence="seq-1"):
        payload = json.dumps({
            "user_id": user_id, "amount": amount, "device_id": device_id,
            "merchant_id": "merchant-1", "timestamp": 1700000000
        })
        return {
            "kinesis": {
                "sequenceNumber": sequence,
                "partitionKey": user_id,
                "data": base64.b64encode(payload.encode()).decode(),
                "approximateArrivalTimestamp": 1700000000.0,
            },
            "eventID": f"shardId-000000000000:{sequence}",
            "eventSource": "aws:kinesis",
        }

    def test_valid_batch_processed_successfully(self):
        mock_writer = MagicMock()
        event = {"Records": [
            self._make_kinesis_record("user-1", 49.99, "dev-1", "seq-1"),
            self._make_kinesis_record("user-2", 99.99, "dev-2", "seq-2"),
        ]}
        with patch.object(streaming, "_get_velocity_writer", return_value=mock_writer), \
             patch.object(streaming, "boto3"):
            resp = streaming.handler(event, MagicMock())

        self.assertEqual(resp["batchItemFailures"], [])
        self.assertEqual(mock_writer.write_transaction_event.call_count, 2)

    def test_json_decode_error_marks_failure(self):
        mock_writer = MagicMock()
        bad_record = {
            "kinesis": {
                "sequenceNumber": "seq-bad",
                "data": base64.b64encode(b"not-json").decode(),
            },
            "eventID": "shardId:seq-bad",
            "eventSource": "aws:kinesis",
        }
        with patch.object(streaming, "_get_velocity_writer", return_value=mock_writer), \
             patch.object(streaming, "boto3"):
            resp = streaming.handler({"Records": [bad_record]}, MagicMock())

        self.assertEqual(len(resp["batchItemFailures"]), 1)
        self.assertEqual(resp["batchItemFailures"][0]["itemIdentifier"], "seq-bad")

    def test_partial_batch_failure_isolates_failed_records(self):
        mock_writer = MagicMock()
        mock_writer.write_transaction_event.side_effect = [None, ConnectionError("shard down")]
        event = {"Records": [
            self._make_kinesis_record("user-1", 49.99, "dev-1", "seq-1"),
            self._make_kinesis_record("user-2", 99.99, "dev-2", "seq-2"),
        ]}
        with patch.object(streaming, "_get_velocity_writer", return_value=mock_writer), \
             patch.object(streaming, "boto3"):
            resp = streaming.handler(event, MagicMock())

        self.assertEqual(len(resp["batchItemFailures"]), 1)
        self.assertEqual(resp["batchItemFailures"][0]["itemIdentifier"], "seq-2")

    def test_empty_batch_returns_no_failures(self):
        with patch.object(streaming, "_get_velocity_writer"), \
             patch.object(streaming, "boto3"):
            resp = streaming.handler({"Records": []}, MagicMock())
        self.assertEqual(resp["batchItemFailures"], [])


if __name__ == "__main__":
    unittest.main()
