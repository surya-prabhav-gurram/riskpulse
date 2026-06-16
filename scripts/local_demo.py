#!/usr/bin/env python3
"""
local_demo.py
=============
Run RiskPulse's scoring pipeline end to end on your laptop, against the local
Redis + DynamoDB Local containers from docker-compose.yml — no AWS account
required. This is the fastest way to see the system actually score traffic.

What it does:
  1. Connects to local Redis (velocity store) and DynamoDB Local (baselines).
  2. Seeds a baseline row for a demo user in the risk_features table.
  3. Simulates the streaming consumer by writing velocity counters via the same
     VelocityWriter the Lambda uses.
  4. Drives the score API handler (pluggable Scorer) end to end to score:
        a) a clean transaction      -> expect allow
        b) a rapid high-value burst -> expect review/block
        c) a velocity-store outage  -> expect fail-closed review
  5. Prints the scores and a PASS/FAIL summary.

Prerequisites:
  docker compose up -d
  python3 scripts/local_init.py        # create local tables
  pip install redis boto3

Run:
  python3 scripts/local_demo.py
"""

import os
import sys
import time

# Point the handlers at the local containers before importing them.
os.environ.setdefault("REDIS_NODES", "localhost:6379")
os.environ.setdefault("RISK_FEATURES_TABLE", "riskpulse-risk-features")
os.environ.setdefault("AWS_REGION", "us-east-1")
os.environ.setdefault("EMIT_METRICS", "false")  # no CloudWatch locally
os.environ.setdefault("AWS_ACCESS_KEY_ID", "local")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "local")

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(_ROOT, "lambda", "score_api"))

DDB_ENDPOINT = os.environ.get("DDB_ENDPOINT", "http://localhost:8000")


def _banner(title):
    print("\n" + "=" * 60)
    print(f"  {title}")
    print("=" * 60)


def main():
    try:
        import boto3
        from velocity_writer import VelocityWriter
    except ImportError as e:
        sys.exit(f"Missing dependency: {e}. Run: pip install redis boto3")

    import importlib.util
    _hp = os.path.join(_ROOT, "lambda", "score_api", "handler.py")
    _spec = importlib.util.spec_from_file_location("rp_score_handler", _hp)
    score_handler = importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(score_handler)

    # Hard-disable CloudWatch metric emission for the local demo, regardless of
    # any EMIT_METRICS value already in the environment. We override both the
    # module constant AND the function so there is no path to a real AWS call
    # (DynamoDB Local has no credentials, so PutMetricData would error/log noise).
    score_handler.EMIT_METRICS = False
    score_handler._emit_decision_metric = lambda decision: None

    # Patch the score handler's DynamoDB table to talk to DynamoDB Local, and
    # inject the velocity writer so the handler never reaches for AWS endpoints.
    ddb = boto3.resource("dynamodb", region_name=os.environ["AWS_REGION"],
                         endpoint_url=DDB_ENDPOINT)
    table = ddb.Table(os.environ["RISK_FEATURES_TABLE"])
    score_handler._ddb_table = table  # inject local table

    writer = VelocityWriter(["localhost:6379"])
    score_handler.velocity_writer = writer  # inject local Redis writer
    demo_user = "demo-user-1"

    _banner("1. Seed baseline in DynamoDB Local")
    table.put_item(Item={
        "user_id": demo_user,
        "avg_txn_amount": "50.0",
        "typical_device_count": 1,
        "txn_count_30d": 120,
        "run_date": "2024-01-01",
    })
    print(f"  Seeded baseline for {demo_user}: avg=$50.00, typical_devices=1")

    failures = []

    def score(amount, device_id="device-a"):
        import json
        event = {
            "rawPath": f"/score/{demo_user}",
            "pathParameters": {"user_id": demo_user},
            "queryStringParameters": {"amount": str(amount), "device_id": device_id},
        }
        resp = score_handler.handler(event, None)
        if not isinstance(resp, dict) or "body" not in resp:
            raise RuntimeError(f"handler returned unexpected response: {resp!r}")
        return json.loads(resp["body"])

    _banner("2. Clean transaction (expect: allow)")
    writer.write_transaction_event(demo_user, 48.0, "device-a")
    time.sleep(0.2)
    r = score(48.0)
    print(f"  decision={r['decision']} score={r['score']} reasons={r.get('reasons')}")
    if r["decision"] != "allow":
        failures.append(f"clean txn expected allow, got {r['decision']}")

    _banner("3. Rapid high-value burst (expect: review or block)")
    for i in range(14):
        writer.write_transaction_event(demo_user, 900.0 + i * 30, f"device-{i}")
    time.sleep(0.2)
    r = score(2500.0, "device-new")
    print(f"  decision={r['decision']} score={r['score']} reasons={r.get('reasons')}")
    if r["decision"] not in ("review", "block"):
        failures.append(f"burst expected review/block, got {r['decision']}")

    _banner("4. Velocity store outage (expect: fail-closed review)")
    # Point the writer at a dead port to simulate a shard outage.
    score_handler.velocity_writer = VelocityWriter(["localhost:6399"])
    r = score(48.0)
    print(f"  decision={r['decision']} reason={r.get('reason')}")
    if r["decision"] != "review" or r.get("reason") != "velocity_unavailable":
        failures.append("outage expected fail-closed review/velocity_unavailable")
    score_handler.velocity_writer = writer  # restore

    _banner("Summary")
    if failures:
        for f in failures:
            print(f"  FAIL: {f}")
        sys.exit(1)
    print("  All local demo checks PASSED ✓")


if __name__ == "__main__":
    main()
