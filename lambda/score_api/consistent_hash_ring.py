"""
consistent_hash_ring.py
=======================
Python port of ConsistentHashRing.java, used by the streaming consumer and the
score API so the Python data path routes a given key to the SAME ElastiCache
shard as the Java shard-router layer.

WHY THIS EXISTS (and why it must match Java exactly):
  The Java layer (ConsistentHashRing.java) owns shard routing for writes that go
  through the WAL/replication path. The Python Lambdas (streaming velocity
  writes, score-API reads) are on the latency-critical hot path and avoid JVM
  startup, so they route in Python. If the two implementations disagreed on
  which shard owns a user, a user's velocity counters could be written to one
  shard and read from another -- silent data loss on the fraud path. This module
  therefore reproduces the Java ring bit-for-bit:

    * 150 virtual nodes per physical node (VIRTUAL_NODES)
    * vnode position key format: "{endpoint}#vnode{i}"  for i in 0..149
    * MD5 digest, first 8 bytes folded big-endian into a 64-bit value
    * that value interpreted as a SIGNED Java long (two's complement)
    * lookup = ceiling entry on the sorted ring, wrapping to the first entry

  test_consistent_hash_ring.py (Python) and RingParityTest.java (Java) both
  assert router/src/test/resources/ring_parity_fixture.json, which is generated
  from THIS implementation -- if either side drifts, one of those tests fails.

This is plain consistent hashing -- adding/removing a node remaps only ~1/N of
keys, NOT all of them (which naive `hash(key) % N` modulo routing would do).
"""

import bisect
import hashlib
from typing import List


VIRTUAL_NODES = 150  # must equal ConsistentHashRing.java VIRTUAL_NODES


def hash_key(key: str) -> int:
    """
    Hash a string to a signed 64-bit ring position, identical to
    ConsistentHashRing.java's hash():

        long hash = 0;
        for (int i = 0; i < 8; i++) hash = (hash << 8) | (digest[i] & 0xFF);

    Java longs are signed two's-complement, so values >= 2^63 wrap negative.
    We reproduce that so the sorted ring ordering matches Java's
    ConcurrentSkipListMap (which orders by signed long).
    """
    digest = hashlib.md5(key.encode("utf-8")).digest()
    h = 0
    for i in range(8):
        h = (h << 8) | digest[i]
    if h >= (1 << 63):  # interpret as signed 64-bit (Java long)
        h -= (1 << 64)
    return h


class ConsistentHashRing:
    """
    Virtual-node consistent hash ring. Mirror of ConsistentHashRing.java.

    Not thread-safe for concurrent add/remove, but reads (get_node) are safe
    once the ring is built. In the Lambda model the ring is constructed once at
    cold start from a fixed REDIS_NODES list and only read thereafter, so no
    locking is needed on the hot path.
    """

    def __init__(self, vnodes_per_node: int = VIRTUAL_NODES):
        self.vnodes_per_node = vnodes_per_node
        self._ring = {}                 # ring_position(signed long) -> endpoint
        self._sorted_positions = []     # sorted positions for ceiling lookup
        self._physical_nodes = []

    def add_node(self, endpoint: str) -> None:
        self._physical_nodes.append(endpoint)
        for i in range(self.vnodes_per_node):
            pos = hash_key(f"{endpoint}#vnode{i}")
            self._ring[pos] = endpoint
        self._sorted_positions = sorted(self._ring.keys())

    def remove_node(self, endpoint: str) -> None:
        self._physical_nodes.remove(endpoint)
        for i in range(self.vnodes_per_node):
            pos = hash_key(f"{endpoint}#vnode{i}")
            self._ring.pop(pos, None)
        self._sorted_positions = sorted(self._ring.keys())

    def get_node(self, key: str) -> str:
        """
        Return the endpoint owning `key`: the first vnode at or clockwise from
        hash(key), wrapping to the first vnode if hash(key) exceeds all
        positions. Equivalent to Java's ceilingEntry(...) with firstEntry()
        fallback. O(log V) where V = total vnodes.
        """
        if not self._sorted_positions:
            raise RuntimeError("Hash ring is empty -- no nodes have been added")
        pos = hash_key(key)
        idx = bisect.bisect_left(self._sorted_positions, pos)
        if idx == len(self._sorted_positions):
            idx = 0  # wrap around
        return self._ring[self._sorted_positions[idx]]

    @property
    def physical_nodes(self) -> List[str]:
        return list(self._physical_nodes)

    def __len__(self) -> int:
        return len(self._ring)
