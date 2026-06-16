"""
Score API Lambda Handler
========================
Read-side entry point, invoked via API Gateway during the auth window:

  GET /score/{user_id}?amount=49.99&device_id=device-abc
  GET /health

Combines:
  - REAL-TIME velocity counters from ElastiCache (via VelocityWriter,
    same connection-pool pattern as the streaming consumer)
  - WARM baseline features from DynamoDB (risk_features table, populated
    by the daily Glue aggregation job)

...into a risk score 0-100 and a decision: allow / review / block.

FAIL-CLOSED CAP DECISION (see docs/ARCHITECTURE.md):
  If the ElastiCache shard for this user's velocity counters is unreachable,
  this handler does NOT fall back to "no velocity data = low risk". It
  returns decision="review" with reason="velocity_unavailable". A missing
  signal on the fraud path is treated as a risk signal itself.

WARM PATH (baselines):
  Baselines are read from the DynamoDB risk_features table (PK=user_id),
  populated daily by the Glue aggregation job. A cache/baseline miss is
  TOLERATED (defaults are conservative).

SCORING:
  Scoring is delegated to a pluggable Scorer (see scoring.py). The default is
  HeuristicScorer (transparent rules); a model-backed scorer can be dropped in
  by implementing the Scorer interface and selecting it via the SCORER env var,
  with no change to this handler. The response carries model_version for
  auditability.

DECISION THRESHOLDS (defined in scoring.py):
  score < 30   -> allow
  30 <= score < 70 -> review
  score >= 70  -> block
"""

import json
import logging
import os

import boto3

from velocity_writer import VelocityWriter
from scoring import FeatureVector, get_scorer

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
RISK_FEATURES_TABLE = os.environ.get("RISK_FEATURES_TABLE", "riskpulse-risk-features")
EMIT_METRICS = os.environ.get("EMIT_METRICS", "true").lower() == "true"

velocity_writer = None
_ddb_table = None
_cloudwatch = None


def _get_velocity_writer() -> VelocityWriter:
    global velocity_writer
    if velocity_writer is None:
        redis_nodes = os.environ.get("REDIS_NODES", "localhost:6379").split(",")
        velocity_writer = VelocityWriter(redis_nodes)
    return velocity_writer


def _get_risk_features_table():
    global _ddb_table
    if _ddb_table is None:
        ddb = boto3.resource("dynamodb", region_name=AWS_REGION)
        _ddb_table = ddb.Table(RISK_FEATURES_TABLE)
    return _ddb_table


def _get_cloudwatch():
    global _cloudwatch
    if _cloudwatch is None:
        _cloudwatch = boto3.client("cloudwatch", region_name=AWS_REGION)
    return _cloudwatch


def handler(event, context):
    # Health route shares this Lambda (see CDK ScoreApi /health route).
    raw_path = (event.get("rawPath") or event.get("path") or "")
    route_key = event.get("routeKey") or ""
    if raw_path.endswith("/health") or "health" in route_key.lower():
        return _health()

    path_params = event.get("pathParameters") or {}
    query_params = event.get("queryStringParameters") or {}

    user_id = path_params.get("user_id")
    if not user_id:
        return _response(400, {"error": "user_id is required in path"})

    try:
        amount = float(query_params.get("amount", "0"))
    except ValueError:
        return _response(400, {"error": "amount must be numeric"})

    device_id = query_params.get("device_id", "unknown")

    writer = _get_velocity_writer()

    # --- Real-time velocity (fail-closed) ---
    try:
        velocity = writer.get_velocity(user_id)
        velocity_available = True
    except Exception as e:
        logger.error("Velocity read failed for user %s: %s", user_id, e)
        velocity = {"txn_count_5m": "0", "txn_sum_5m": "0", "distinct_devices_24h": "0"}
        velocity_available = False

    # --- Warm baseline from DynamoDB (cache miss tolerated -- defaults are conservative) ---
    baseline = _read_baseline(user_id)
    baseline_avg = float(baseline.get("avg_txn_amount", 50.0))
    baseline_devices = int(float(baseline.get("typical_device_count", 1)))

    if not velocity_available:
        _emit_decision_metric("review")
        return _response(200, {
            "user_id": user_id,
            "score": None,
            "decision": "review",
            "reason": "velocity_unavailable",
            "detail": "Could not reach velocity store; routing to manual review per fail-closed policy.",
        })

    result = get_scorer().score(FeatureVector(
        amount=amount,
        txn_count_5m=int(velocity["txn_count_5m"]),
        txn_sum_5m=float(velocity["txn_sum_5m"]),
        distinct_devices_24h=int(velocity["distinct_devices_24h"]),
        baseline_avg=baseline_avg,
        baseline_devices=baseline_devices,
    ))

    _emit_decision_metric(result.decision)

    return _response(200, {
        "user_id": user_id,
        "score": result.score,
        "decision": result.decision,
        "reasons": result.reasons,
        "model_version": result.model_version,
        "velocity": velocity,
        "baseline": {
            "avg_txn_amount": baseline_avg,
            "typical_device_count": baseline_devices,
        },
    })


def _read_baseline(user_id):
    """
    Read the precomputed daily baseline for a user from the DynamoDB
    risk_features table. Returns an empty dict on miss or read error --
    a missing baseline is tolerated (the velocity signals still apply).
    """
    try:
        table = _get_risk_features_table()
        resp = table.get_item(Key={"user_id": str(user_id)})
        return resp.get("Item", {}) or {}
    except Exception as e:
        logger.warning("Baseline read failed for user %s: %s", user_id, e)
        return {}


def _health():
    """Health check: pings every Redis shard and reports per-node status."""
    try:
        writer = _get_velocity_writer()
        node_status = writer.health_check()
        healthy = all(node_status.values()) if node_status else False
        return _response(200 if healthy else 503, {
            "status": "healthy" if healthy else "degraded",
            "shards": node_status,
        })
    except Exception as e:
        logger.error("Health check failed: %s", e)
        return _response(503, {"status": "down", "error": str(e)})


def _emit_decision_metric(decision):
    """
    Publish a per-decision counter and a BlockRatePercent gauge so the
    riskpulse-block-rate-spike alarm and the ops dashboard have live data.
    Best-effort: never raises into the scoring path.
    """
    if not EMIT_METRICS:
        return
    try:
        cw = _get_cloudwatch()
        cw.put_metric_data(
            Namespace="RiskPulse",
            MetricData=[
                {
                    "MetricName": "ScoreDecision",
                    "Dimensions": [{"Name": "Decision", "Value": decision}],
                    "Value": 1,
                    "Unit": "Count",
                },
                {
                    "MetricName": "BlockRatePercent",
                    "Value": 100.0 if decision == "block" else 0.0,
                    "Unit": "Percent",
                },
            ],
        )
    except Exception as e:
        logger.warning("Failed to publish decision metric: %s", e)


def _response(status_code, body):
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body),
    }
