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
  TOLERATED (defaults are conservative) -- unlike a velocity miss, a missing
  baseline does not blind the velocity-based fraud signals, so we degrade
  gracefully rather than failing closed.

SCORING (transparent heuristic for the portfolio project -- swap for a real model):
  - High transaction velocity (txn_count_5m) raises the score
  - High dollar velocity (txn_sum_5m) relative to baseline avg raises the score
  - New/many distinct devices in 24h raises the score
  - Amount far above the user's baseline average raises the score

DECISION THRESHOLDS:
  score < 30   -> allow
  30 <= score < 70 -> review
  score >= 70  -> block

CUSTOM METRICS:
  Emits RiskPulse/BlockRatePercent and RiskPulse/ScoreDecision counters to
  CloudWatch so the block-rate alarm and ops dashboard have data to chart.
  Metric publishing never blocks or fails the scoring response.
"""

import json
import logging
import os

import boto3

from velocity_writer import VelocityWriter

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
RISK_FEATURES_TABLE = os.environ.get("RISK_FEATURES_TABLE", "riskpulse-risk-features")
EMIT_METRICS = os.environ.get("EMIT_METRICS", "true").lower() == "true"

# Module-level singletons -- initialized once per warm Lambda container.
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
    """Lazy DynamoDB table resource (warm-start reuse)."""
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

    score, reasons = _compute_score(
        amount=amount,
        txn_count_5m=int(velocity["txn_count_5m"]),
        txn_sum_5m=float(velocity["txn_sum_5m"]),
        distinct_devices_24h=int(velocity["distinct_devices_24h"]),
        baseline_avg=baseline_avg,
        baseline_devices=baseline_devices,
    )

    decision = _decide(score)
    _emit_decision_metric(decision)

    return _response(200, {
        "user_id": user_id,
        "score": score,
        "decision": decision,
        "reasons": reasons,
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


def _compute_score(amount, txn_count_5m, txn_sum_5m, distinct_devices_24h,
                    baseline_avg, baseline_devices):
    score = 0
    reasons = []

    # Velocity: more than 5 transactions in 5 minutes is unusual
    if txn_count_5m > 10:
        score += 35
        reasons.append("high_txn_velocity")
    elif txn_count_5m > 5:
        score += 15
        reasons.append("elevated_txn_velocity")

    # Amount vs baseline
    if baseline_avg > 0:
        ratio = amount / baseline_avg
        if ratio > 5:
            score += 30
            reasons.append("amount_far_above_baseline")
        elif ratio > 2:
            score += 10
            reasons.append("amount_above_baseline")

    # Dollar velocity
    if baseline_avg > 0 and txn_sum_5m > baseline_avg * 10:
        score += 20
        reasons.append("high_dollar_velocity")

    # Device fanout
    if distinct_devices_24h > max(baseline_devices * 3, 3):
        score += 25
        reasons.append("unusual_device_fanout")

    return min(score, 100), reasons


def _decide(score):
    if score >= 70:
        return "block"
    if score >= 30:
        return "review"
    return "allow"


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
                    # 100 when this request blocked, 0 otherwise -- the alarm
                    # uses Average over 10 min, which yields the block rate %.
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
