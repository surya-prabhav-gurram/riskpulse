"""
Ingest Lambda Handler
=====================
Receives transaction events via API Gateway (HTTP API) and publishes them to
the Kinesis txn-events stream for asynchronous velocity-counter processing.

This is the write-side entry point. Calling services (e.g. a payment gateway
simulator) POST a transaction event here; this Lambda validates the shape and
puts it on Kinesis, returning quickly (the streaming consumer does the Redis
work asynchronously).

REQUEST:
  POST /events
  {
    "user_id": "123",
    "amount": 49.99,
    "device_id": "device-abc",
    "merchant_id": "merchant-456",
    "timestamp": 1234567890   (optional, defaults to now)
  }

RESPONSE:
  202 Accepted: {"status": "queued", "sequence_number": "..."}
  400 Bad Request: {"error": "..."}

PARTITION KEY:
  user_id is used as the Kinesis partition key so all events for a given user
  land on the same shard in order -- important for velocity counters, which
  are inherently sequential per user.
"""

import json
import logging
import os
import time

import boto3

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

kinesis = boto3.client("kinesis", region_name=os.environ.get("AWS_REGION", "us-east-1"))
STREAM_NAME = os.environ.get("STREAM_NAME", "riskpulse-txn-events")

REQUIRED_FIELDS = ("user_id", "amount", "device_id")


def handler(event, context):
    try:
        body = json.loads(event.get("body") or "{}")
    except json.JSONDecodeError:
        return _response(400, {"error": "Invalid JSON body"})

    missing = [f for f in REQUIRED_FIELDS if f not in body]
    if missing:
        return _response(400, {"error": f"Missing required fields: {missing}"})

    try:
        amount = float(body["amount"])
    except (TypeError, ValueError):
        return _response(400, {"error": "amount must be a number"})

    record = {
        "user_id": str(body["user_id"]),
        "amount": amount,
        "device_id": str(body["device_id"]),
        "merchant_id": str(body.get("merchant_id", "unknown")),
        "timestamp": int(body.get("timestamp", time.time())),
    }

    try:
        result = kinesis.put_record(
            StreamName=STREAM_NAME,
            Data=json.dumps(record).encode("utf-8"),
            PartitionKey=record["user_id"],
        )
    except Exception as e:
        logger.error("Kinesis put_record failed: %s", e, exc_info=True)
        return _response(500, {"error": "Failed to queue event"})

    return _response(202, {
        "status": "queued",
        "sequence_number": result["SequenceNumber"],
        "shard_id": result["ShardId"],
    })


def _response(status_code, body):
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body),
    }
