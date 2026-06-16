#!/usr/bin/env python3
"""
loadgen.py
==========
Traffic generator and end-to-end smoke test for a deployed RiskPulse stack.

It drives the two public HTTP endpoints:
  POST {events_url}/events        -- enqueue transaction events
  GET  {score_url}/score/{user}   -- fetch the resulting risk score + decision

Two modes:

  --smoke   A fast, deterministic acceptance check. Sends a clean transaction
            for one user (expects allow), then a burst of rapid high-value
            transactions for another user, waits for the streaming consumer to
            update the velocity counters, and asserts the score escalates to
            review/block. Exits non-zero if expectations are not met -- suitable
            for CI / post-deploy gating.

  (default) A continuous load mode: a mix of normal users and a few "fraud"
            users generating bursts, useful for populating the ops dashboard
            with live data during a demo.

URL resolution:
  Pass --events-url and --score-url directly, OR pass --from-outputs pointing
  at the cdk-outputs.json written by scripts/deploy.sh and the URLs are read
  from there automatically.

Dependencies: standard library only (urllib). No requests/boto3 needed.

Examples:
  python3 scripts/loadgen.py --from-outputs build/cdk-outputs.json --smoke
  python3 scripts/loadgen.py --from-outputs build/cdk-outputs.json --rate 20 --duration 120
  python3 scripts/loadgen.py --events-url https://abc.execute-api... \\
                             --score-url  https://def.execute-api... --smoke
"""

import argparse
import json
import random
import sys
import time
import urllib.error
import urllib.request
from typing import Optional, Tuple


def _post_json(url: str, payload: dict, timeout: float = 10.0) -> Tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return resp.status, (json.loads(body) if body else {})
    except urllib.error.HTTPError as e:
        return e.code, {"error": e.read().decode("utf-8", "ignore")}


def _get_json(url: str, timeout: float = 10.0) -> Tuple[int, dict]:
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return resp.status, (json.loads(body) if body else {})
    except urllib.error.HTTPError as e:
        return e.code, {"error": e.read().decode("utf-8", "ignore")}


def _resolve_urls(args) -> Tuple[str, str]:
    events_url, score_url = args.events_url, args.score_url
    if args.from_outputs:
        with open(args.from_outputs) as f:
            outputs = json.load(f)
        # cdk-outputs.json is {stackName: {OutputKey: value, ...}}
        first = list(outputs.values())[0]
        events_url = events_url or first.get("EventsApiUrl")
        score_url = score_url or first.get("ScoreApiUrl")
    if not events_url or not score_url:
        sys.exit("ERROR: could not resolve both --events-url and --score-url "
                 "(provide them directly or via --from-outputs).")
    return events_url.rstrip("/"), score_url.rstrip("/")


def _send_event(events_url: str, user_id: str, amount: float, device_id: str) -> bool:
    status, body = _post_json(f"{events_url}/events", {
        "user_id": user_id,
        "amount": round(amount, 2),
        "device_id": device_id,
        "merchant_id": f"merchant-{random.randint(1, 20)}",
    })
    return status == 202


def _score(score_url: str, user_id: str, amount: float, device_id: str) -> dict:
    status, body = _get_json(
        f"{score_url}/score/{user_id}?amount={amount}&device_id={device_id}"
    )
    body["_status"] = status
    return body


def run_smoke(events_url: str, score_url: str, settle_seconds: int) -> int:
    print(f"Smoke test against:\n  events: {events_url}\n  score:  {score_url}\n")
    failures = []

    # 1. Health check
    status, body = _get_json(f"{score_url}/health")
    print(f"[health] HTTP {status}: {json.dumps(body)}")
    if status not in (200, 503):
        failures.append("health endpoint did not respond with 200/503")

    # 2. Clean user -> expect allow
    clean_user = f"smoke-clean-{random.randint(1000, 9999)}"
    _send_event(events_url, clean_user, 42.00, "device-clean")
    print(f"[clean] sent 1 event for {clean_user}; waiting {settle_seconds}s for consumer...")
    time.sleep(settle_seconds)
    result = _score(score_url, clean_user, 42.00, "device-clean")
    print(f"[clean] score: {json.dumps(result)}")
    if result.get("decision") != "allow":
        failures.append(f"clean user expected 'allow', got '{result.get('decision')}'")

    # 3. Fraud-like burst -> expect review or block
    fraud_user = f"smoke-fraud-{random.randint(1000, 9999)}"
    burst = 15
    print(f"[fraud] sending {burst} rapid high-value events for {fraud_user}...")
    sent = 0
    for i in range(burst):
        if _send_event(events_url, fraud_user, 800.0 + i * 50, f"device-{i}"):
            sent += 1
    print(f"[fraud] {sent}/{burst} events accepted; waiting {settle_seconds}s...")
    time.sleep(settle_seconds)
    result = _score(score_url, fraud_user, 2000.0, "device-new")
    print(f"[fraud] score: {json.dumps(result)}")
    if result.get("decision") not in ("review", "block"):
        failures.append(
            f"fraud user expected 'review'/'block', got '{result.get('decision')}' "
            f"(score={result.get('score')})"
        )

    print()
    if failures:
        print("SMOKE TEST FAILED:")
        for f in failures:
            print(f"  - {f}")
        return 1
    print("SMOKE TEST PASSED ✓")
    return 0


def run_load(events_url: str, score_url: str, rate: int, duration: int) -> int:
    print(f"Generating ~{rate} txn/s for {duration}s against {events_url}\n")
    normal_users = [f"user-{i}" for i in range(1, 51)]
    fraud_users = [f"fraud-{i}" for i in range(1, 4)]
    devices = [f"device-{i}" for i in range(1, 11)]

    end = time.time() + duration
    sent = 0
    interval = 1.0 / max(rate, 1)
    while time.time() < end:
        if random.random() < 0.08:  # 8% fraud-like bursts
            user = random.choice(fraud_users)
            amount = random.uniform(500, 3000)
            device = random.choice([f"device-x{random.randint(1, 30)}"])
        else:
            user = random.choice(normal_users)
            amount = random.uniform(5, 120)
            device = random.choice(devices)
        if _send_event(events_url, user, amount, device):
            sent += 1
        if sent % 50 == 0 and sent:
            print(f"  sent {sent} events...")
        time.sleep(interval)

    print(f"\nDone. Sent {sent} events. Check the ops dashboard for live charts.")
    return 0


def main():
    p = argparse.ArgumentParser(description="RiskPulse load generator / smoke test")
    p.add_argument("--events-url", help="POST events API base URL")
    p.add_argument("--score-url", help="GET score API base URL")
    p.add_argument("--from-outputs", help="Path to cdk-outputs.json to read URLs from")
    p.add_argument("--smoke", action="store_true", help="Run the smoke test and exit")
    p.add_argument("--settle", type=int, default=8,
                   help="Seconds to wait for the streaming consumer (smoke mode)")
    p.add_argument("--rate", type=int, default=10, help="Events/sec (load mode)")
    p.add_argument("--duration", type=int, default=60, help="Seconds (load mode)")
    args = p.parse_args()

    random.seed()
    events_url, score_url = _resolve_urls(args)

    if args.smoke:
        sys.exit(run_smoke(events_url, score_url, args.settle))
    sys.exit(run_load(events_url, score_url, args.rate, args.duration))


if __name__ == "__main__":
    main()
