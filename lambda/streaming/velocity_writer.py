"""
VelocityWriter
==============
Writes streaming transaction events to ElastiCache Redis via connection pools.
One connection pool per shard node -- pools are kept warm between Lambda invocations.

This module is the Python-layer equivalent of ReplicationManager.java's
writeTransactionEvent() method. For the batch baseline pipeline, baselines are
written to DynamoDB by the Glue job and read by the score API (the warm path);
Redis here only holds the real-time velocity counters (the hot path). For the
streaming consumer (Python Lambda) this Python client is used to avoid JVM
startup overhead on the hot path.

REDIS STRUCTURES WRITTEN PER TRANSACTION:
  user:{id}:txn_count_5m   -- INCR + EXPIRE(300)   rolling 5-minute transaction count
  user:{id}:txn_sum_5m     -- INCRBYFLOAT + EXPIRE(300) rolling 5-minute dollar sum
  user:{id}:devices_24h    -- SADD + EXPIRE(86400) distinct device fingerprints in 24h

PIPELINE STRATEGY:
  All three structures for a given user live on the same shard (keyed by user_id),
  so one pipeline round trip per transaction covers all velocity updates.

FAIL-CLOSED READS:
  get_velocity() does NOT swallow connection errors. A caller (score API) that
  cannot read velocity counters must treat the transaction as "insufficient
  signal" and route to manual review -- never substitute zeros, which would
  silently produce a low-risk score on exactly the kind of request (cache
  unavailable, possibly under load/attack) that most needs scrutiny.

NODE SELECTION:
  _get_node() routes via the ConsistentHashRing (consistent_hash_ring.py), a
  bit-exact Python port of ConsistentHashRing.java. The Python streaming
  consumer and the Java router therefore route a given user to the SAME shard,
  and adding/removing a shard remaps only ~1/N of keys (not all of them).
"""

import logging
from typing import Dict, List

from redis import Redis
from redis.connection import ConnectionPool

from consistent_hash_ring import ConsistentHashRing

logger = logging.getLogger(__name__)


class VelocityWriter:
    """
    Writes transaction velocity counters to ElastiCache.
    Maintains one connection pool per shard node, reused across Lambda invocations.
    """

    TXN_WINDOW_TTL = 300       # 5 minutes
    DEVICE_WINDOW_TTL = 86400  # 24 hours

    def __init__(self, node_endpoints: List[str], wal=None):
        """
        Initialize connection pools for all shard nodes and build the routing
        ring from the same endpoints (so routing matches the Java layer).

        Args:
            node_endpoints: List of ElastiCache endpoint strings, e.g.
                           ["master.riskpulse.abc123.use1.cache.amazonaws.com:6379"]
            wal: Optional WriteAheadLog. When provided, a failed velocity write
                 is recorded to the WAL (WAL-on-failure) before the error is
                 re-raised for Kinesis redelivery. When None (e.g. the read-only
                 score API, or unit tests), writes behave exactly as before.
        """
        self.wal = wal
        self.pools: Dict[str, ConnectionPool] = {}
        for endpoint in node_endpoints:
            host, port = self._parse_endpoint(endpoint)
            self.pools[endpoint] = ConnectionPool(
                host=host,
                port=port,
                max_connections=10,
                socket_connect_timeout=2,
                socket_timeout=2,
                retry_on_timeout=True,
                decode_responses=True,
            )
        self.nodes = node_endpoints
        self._ring = ConsistentHashRing()
        for endpoint in node_endpoints:
            self._ring.add_node(endpoint)
        logger.info("VelocityWriter initialized with %d nodes", len(node_endpoints))

    def write_transaction_event(
        self,
        user_id: str,
        amount: float,
        device_id: str,
    ) -> None:
        """
        Update velocity counters for one transaction in a single pipeline.

        Args:
            user_id: User identifier
            amount: Transaction amount (USD)
            device_id: Device fingerprint string
        """
        node = self._get_node(user_id)
        count_key = f"user:{user_id}:txn_count_5m"
        sum_key = f"user:{user_id}:txn_sum_5m"
        devices_key = f"user:{user_id}:devices_24h"

        try:
            client = Redis(connection_pool=self.pools[node])
            pipe = client.pipeline(transaction=False)
            pipe.incr(count_key)
            pipe.expire(count_key, self.TXN_WINDOW_TTL)
            pipe.incrbyfloat(sum_key, amount)
            pipe.expire(sum_key, self.TXN_WINDOW_TTL)
            pipe.sadd(devices_key, device_id)
            pipe.expire(devices_key, self.DEVICE_WINDOW_TTL)
            pipe.execute()
        except Exception as e:
            # WAL-on-failure: durably record that this write did not reach Redis,
            # then re-raise so the handler reports the record in batchItemFailures
            # and Kinesis redelivers it. The WAL entry survives process death;
            # the re-raise drives the normal retry. See wal.py for the rationale.
            if self.wal is not None:
                self.wal.record_failed_write(
                    key=f"user:{user_id}:velocity",
                    fields={"amount": amount, "device_id": device_id},
                    ttl_seconds=self.TXN_WINDOW_TTL,
                    node_endpoint=node,
                    reason=f"{type(e).__name__}: {e}",
                )
            raise

    def get_velocity(self, user_id: str) -> Dict[str, str]:
        """
        Read current velocity counters for a user. FAILS CLOSED: connection
        errors propagate to the caller rather than returning zeros.

        Returns:
            Dict with txn_count_5m, txn_sum_5m, distinct_devices_24h
        """
        node = self._get_node(user_id)
        count_key = f"user:{user_id}:txn_count_5m"
        sum_key = f"user:{user_id}:txn_sum_5m"
        devices_key = f"user:{user_id}:devices_24h"

        client = Redis(connection_pool=self.pools[node])
        pipe = client.pipeline(transaction=False)
        pipe.get(count_key)
        pipe.get(sum_key)
        pipe.scard(devices_key)
        count, total, devices = pipe.execute()

        return {
            "txn_count_5m": count or "0",
            "txn_sum_5m": total or "0",
            "distinct_devices_24h": str(devices or 0),
        }

    def health_check(self) -> Dict[str, bool]:
        """Ping all shard nodes -- used by the /health endpoint."""
        status = {}
        for endpoint, pool in self.pools.items():
            try:
                client = Redis(connection_pool=pool)
                client.ping()
                status[endpoint] = True
            except Exception as e:
                logger.error("Health check failed for %s: %s", endpoint, e)
                status[endpoint] = False
        return status

    def _get_node(self, key: str) -> str:
        """
        Select the shard for a key via the consistent hash ring. For a
        single-node deployment (dev) the ring trivially returns that node.
        Routes identically to ConsistentHashRing.java for the same key.
        """
        return self._ring.get_node(key)

    @staticmethod
    def _parse_endpoint(endpoint: str):
        parts = endpoint.split(":")
        host = parts[0]
        port = int(parts[1]) if len(parts) > 1 else 6379
        return host, port
