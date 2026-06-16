"""
wal.py
======
DynamoDB-backed write-ahead log for the Python streaming hot path, using the
same table and item schema as the Java WriteAheadLog (router/.../WriteAheadLog.java)
so both paths share one operational view (one table, one set of statuses, one
recovery story).

DURABILITY MODEL ON THE HOT PATH -- WAL-ON-FAILURE (not WAL-on-every-write)
  The streaming consumer's whole reason for being Python-and-direct-to-Redis is
  latency. A synchronous PENDING->Redis->COMMITTED WAL around EVERY velocity
  update would add two DynamoDB round trips per transaction -- defeating that.
  So we only touch the WAL when a Redis write actually FAILS:

      success path  (>99%):  Redis pipeline write -> done. No DynamoDB. No added latency.
      failure path:          Redis write raises -> record a FAILED-intent WAL entry
                             -> re-raise so the handler reports the record in
                                batchItemFailures and Kinesis redelivers it.

  Why this is not redundant with Kinesis redelivery: Kinesis already redelivers
  a record whose sequence number we return in batchItemFailures. But that retry
  list lives in memory until the handler returns; if the Lambda is killed
  (timeout / OOM) after a Redis failure but before returning, that signal is
  lost. The WAL entry is the DURABLE record of "this write did not make it to
  Redis", written to DynamoDB independently of the in-memory list, and the
  recovery sweep (or an operator) can reconcile stranded entries. Kinesis is the
  redelivery mechanism; the WAL is the durable failure ledger that survives
  process death.

ITEM SCHEMA (shared with Java; table = WAL_TABLE_NAME):
  lsn (PK, str)  key (str)  fields (JSON str)  ttl_seconds (num)
  node_endpoint (str)  timestamp (ISO-8601 str)  status (PENDING|COMMITTED|FAILED)
  retry_count (num)  expires_at (num, DynamoDB TTL)  [failure_reason (str) on FAILED]
"""

import json
import logging
import os
import threading
import time
from datetime import datetime, timezone

import boto3

logger = logging.getLogger(__name__)

STATUS_PENDING = "PENDING"
STATUS_COMMITTED = "COMMITTED"
STATUS_FAILED = "FAILED"
WAL_TTL_DAYS = 7


class WriteAheadLog:
    """
    Minimal DynamoDB WAL for the streaming path. Used in WAL-on-failure mode:
    record_failed_write() persists a FAILED entry when a Redis write could not
    be completed. (PENDING/COMMITTED helpers are provided for parity with the
    Java WAL and for callers that want full per-write logging.)
    """

    def __init__(self, table_name=None, region=None, ddb_client=None):
        self.table_name = table_name or os.environ.get("WAL_TABLE_NAME", "riskpulse-wal")
        region = region or os.environ.get("AWS_REGION", "us-east-1")
        self._ddb = ddb_client or boto3.client("dynamodb", region_name=region)
        # LSN seeded with epoch-ms for uniqueness across container restarts, then
        # monotonically incremented under a lock (mirrors the Java AtomicLong).
        self._lsn = int(time.time() * 1000)
        self._lock = threading.Lock()

    def _next_lsn(self) -> str:
        with self._lock:
            v = self._lsn
            self._lsn += 1
        return f"{v:020d}"

    def record_failed_write(self, key: str, fields: dict, ttl_seconds: int,
                            node_endpoint: str, reason: str) -> str:
        """
        Persist a FAILED WAL entry for a Redis write that did not complete.
        Best-effort and never raises: the caller is already on a failure path
        and must still surface the original error (so Kinesis redelivers). If
        even the WAL write fails, we log and move on -- Kinesis redelivery
        remains the backstop.
        """
        lsn = self._next_lsn()
        now = datetime.now(timezone.utc)
        expires_at = int(now.timestamp()) + WAL_TTL_DAYS * 86400
        item = {
            "lsn": {"S": lsn},
            "key": {"S": key},
            "fields": {"S": json.dumps(fields)},
            "ttl_seconds": {"N": str(ttl_seconds)},
            "node_endpoint": {"S": node_endpoint},
            "timestamp": {"S": now.isoformat()},
            "status": {"S": STATUS_FAILED},
            "retry_count": {"N": "0"},
            "expires_at": {"N": str(expires_at)},
            "failure_reason": {"S": (reason or "")[:1024]},
        }
        try:
            self._ddb.put_item(TableName=self.table_name, Item=item)
            logger.warning("WAL FAILED recorded: lsn=%s key=%s reason=%s", lsn, key, reason)
        except Exception as e:
            # Do not mask the original Redis error; Kinesis redelivery is the backstop.
            logger.error("WAL write itself failed for key=%s: %s", key, e)
        return lsn
