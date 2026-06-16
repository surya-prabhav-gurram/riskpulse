"""
Kinesis Stream Consumer Lambda Handler
=======================================
Triggered by Kinesis Data Streams -- processes batches of transaction events
and writes velocity-counter updates to ElastiCache via VelocityWriter.

KINESIS TRIGGER CONFIGURATION (set in CDK):
  - Event source: Kinesis stream (txn-events)
  - Batch size: 100 records
  - Batch window: 1 second (low latency -- velocity counters must be fresh
    for the scoring path, unlike a recsys feature store where 5s is fine)
  - Starting position: TRIM_HORIZON (process from beginning on first deploy)
  - Bisect on error: True (retry only failed records, not full batch)
  - Maximum retry attempts: 3

LAMBDA EXECUTION MODEL:
  Lambda reuses the execution environment between invocations (warm start).
  The VelocityWriter is initialized once at module level and reused -- this
  avoids reconnecting to ElastiCache on every invocation (would add ~50ms
  per call). On cold start, initialization takes ~200ms including Redis
  connection pool setup.

ERROR HANDLING -- PARTIAL BATCH FAILURE:
  If individual records fail, we report batchItemFailures so Kinesis retries
  only those records. Without this, Kinesis would retry the entire batch,
  causing duplicate processing of successful records.
"""

import base64
import json
import logging
import os
import time
from typing import Any

import boto3

from velocity_writer import VelocityWriter
from wal import WriteAheadLog

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Module-level initialization -- runs once per Lambda container (warm start reuse)
velocity_writer = None


def _get_velocity_writer() -> VelocityWriter:
    """Lazy singleton -- initialize on first invocation, reuse on warm starts."""
    global velocity_writer
    if velocity_writer is None:
        redis_nodes = os.environ.get("REDIS_NODES", "localhost:6379").split(",")
        logger.info("Initializing VelocityWriter with nodes: %s", redis_nodes)
        # WAL-on-failure durability: a velocity write that cannot reach Redis is
        # recorded to the DynamoDB WAL before the error propagates to the batch
        # response (which makes Kinesis redeliver the record). See wal.py.
        wal = WriteAheadLog()
        velocity_writer = VelocityWriter(redis_nodes, wal=wal)
    return velocity_writer


def handler(event: dict, context: Any) -> dict:
    """
    Main Lambda handler for Kinesis stream consumer.

    EVENT STRUCTURE:
    {
        "Records": [
            {
                "kinesis": {
                    "partitionKey": "user_123",
                    "data": "<base64 encoded JSON>",
                    "sequenceNumber": "...",
                    "approximateArrivalTimestamp": 1234567890.123
                },
                "eventID": "shardId-000000000000:49...",
                "eventSource": "aws:kinesis"
            }
        ]
    }

    EXPECTED RECORD PAYLOAD (decoded JSON):
    {
        "user_id": "123",
        "amount": 49.99,
        "device_id": "device-abc",
        "merchant_id": "merchant-456",
        "timestamp": 1234567890
    }

    RETURNS:
    {"batchItemFailures": [...]} -- empty list means all records processed
    successfully. Non-empty list tells Kinesis which sequence numbers to retry.
    """
    records = event.get("Records", [])
    logger.info("Processing batch of %d Kinesis records", len(records))

    writer = _get_velocity_writer()
    batch_item_failures = []
    processed = 0
    start_time = time.time()

    for record in records:
        sequence_number = record["kinesis"]["sequenceNumber"]
        try:
            raw_data = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
            event_data = json.loads(raw_data)

            user_id = str(event_data["user_id"])
            amount = float(event_data["amount"])
            device_id = str(event_data.get("device_id", "unknown"))

            writer.write_transaction_event(
                user_id=user_id,
                amount=amount,
                device_id=device_id,
            )
            processed += 1

        except json.JSONDecodeError as e:
            logger.error("Failed to decode record %s: %s", sequence_number, e)
            # JSON errors are permanent failures -- do not retry (would keep failing)
            batch_item_failures.append({"itemIdentifier": sequence_number})

        except KeyError as e:
            logger.error("Missing required field in record %s: %s", sequence_number, e)
            batch_item_failures.append({"itemIdentifier": sequence_number})

        except ConnectionError as e:
            logger.error("Redis connection error for record %s: %s", sequence_number, e)
            # Connection errors are transient -- retry
            batch_item_failures.append({"itemIdentifier": sequence_number})

        except Exception as e:
            logger.error("Unexpected error processing record %s: %s", sequence_number, e, exc_info=True)
            batch_item_failures.append({"itemIdentifier": sequence_number})

    elapsed_ms = (time.time() - start_time) * 1000
    logger.info(
        "Batch complete: %d processed, %d failed, %.1fms total (%.2fms/record)",
        processed,
        len(batch_item_failures),
        elapsed_ms,
        elapsed_ms / max(len(records), 1),
    )

    # Publish custom CloudWatch metric for processing latency
    try:
        cloudwatch = boto3.client("cloudwatch", region_name=os.environ.get("AWS_REGION", "us-east-1"))
        cloudwatch.put_metric_data(
            Namespace="RiskPulse",
            MetricData=[
                {
                    "MetricName": "StreamingBatchLatencyMs",
                    "Value": elapsed_ms,
                    "Unit": "Milliseconds",
                },
                {
                    "MetricName": "StreamingRecordsProcessed",
                    "Value": processed,
                    "Unit": "Count",
                },
                {
                    "MetricName": "StreamingBatchFailures",
                    "Value": len(batch_item_failures),
                    "Unit": "Count",
                },
            ],
        )
    except Exception as e:
        logger.warning("Failed to publish CloudWatch metrics: %s", e)

    return {"batchItemFailures": batch_item_failures}
