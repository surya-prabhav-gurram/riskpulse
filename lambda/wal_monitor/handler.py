"""
WAL Monitor Lambda Handler
==========================
Scheduled (EventBridge, every 1 minute) Lambda that publishes the count of
PENDING write-ahead-log entries to CloudWatch as RiskPulse/WalPendingCount.

WHY THIS EXISTS:
  The riskpulse-wal-pending-high alarm fires when too many WAL entries are
  stuck PENDING (i.e. Redis writes are failing and the background recovery
  thread is falling behind). Something has to *emit* that metric on a cadence
  independent of request traffic -- otherwise the alarm has no data during an
  outage, which is exactly when you need it. This monitor does that.

QUERY STRATEGY:
  Uses the status-timestamp-index GSI (PK=status) so we Query for PENDING
  entries rather than Scanning the whole table. We only need the count, so we
  request Select=COUNT and page through to a total.

This is intentionally tiny and dependency-free (boto3 only) so it stays well
under the Lambda cold-start budget for a 1-minute schedule.
"""

import logging
import os

import boto3

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
WAL_TABLE_NAME = os.environ.get("WAL_TABLE_NAME", "riskpulse-wal")
WAL_STATUS_INDEX = os.environ.get("WAL_STATUS_INDEX", "status-timestamp-index")

_dynamodb = None
_cloudwatch = None


def _ddb():
    global _dynamodb
    if _dynamodb is None:
        _dynamodb = boto3.client("dynamodb", region_name=AWS_REGION)
    return _dynamodb


def _cw():
    global _cloudwatch
    if _cloudwatch is None:
        _cloudwatch = boto3.client("cloudwatch", region_name=AWS_REGION)
    return _cloudwatch


def _count_status(status: str) -> int:
    """Count WAL entries in a given status via the GSI (Query, not Scan)."""
    ddb = _ddb()
    total = 0
    kwargs = {
        "TableName": WAL_TABLE_NAME,
        "IndexName": WAL_STATUS_INDEX,
        "KeyConditionExpression": "#s = :status",
        "ExpressionAttributeNames": {"#s": "status"},
        "ExpressionAttributeValues": {":status": {"S": status}},
        "Select": "COUNT",
    }
    while True:
        resp = ddb.query(**kwargs)
        total += resp.get("Count", 0)
        lek = resp.get("LastEvaluatedKey")
        if not lek:
            break
        kwargs["ExclusiveStartKey"] = lek
    return total


def handler(event, context):
    pending = _count_status("PENDING")
    failed = _count_status("FAILED")
    logger.info("WAL status counts: pending=%d failed=%d", pending, failed)

    try:
        _cw().put_metric_data(
            Namespace="RiskPulse",
            MetricData=[
                {"MetricName": "WalPendingCount", "Value": pending, "Unit": "Count"},
                {"MetricName": "WalFailedCount", "Value": failed, "Unit": "Count"},
            ],
        )
    except Exception as e:
        logger.warning("Failed to publish WAL metrics: %s", e)

    return {"pending": pending, "failed": failed}
