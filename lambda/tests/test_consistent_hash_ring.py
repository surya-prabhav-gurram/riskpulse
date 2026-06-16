"""
tests/test_consistent_hash_ring.py
==================================
Unit tests for the Python ConsistentHashRing (consistent_hash_ring.py), the
port of ConsistentHashRing.java used on the Lambda hot path.

Verifies the three properties that make it real consistent hashing rather than
modulo routing:
  1. Determinism: the same key always maps to the same node.
  2. Balance: with 150 vnodes/node, load is within a few percent of even.
  3. Minimal remap: adding/removing a node moves only ~1/N of keys, not all.

Cross-language parity with the Java ring is asserted via the shared fixture
(router/src/test/resources/ring_parity_fixture.json), which RingParityTest.java
also asserts -- if either side drifts, one of these tests fails.
"""

import json
import os
import sys
import unittest
from collections import Counter

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_LAMBDA_DIR = os.path.dirname(_TESTS_DIR)
_REPO_ROOT = os.path.dirname(_LAMBDA_DIR)
sys.path.insert(0, os.path.join(_LAMBDA_DIR, "score_api"))

from consistent_hash_ring import ConsistentHashRing, hash_key, VIRTUAL_NODES

_FIXTURE = os.path.join(
    _REPO_ROOT, "router", "src", "test", "resources", "ring_parity_fixture.json")


def _ring(nodes=("node1:6379", "node2:6379", "node3:6379")):
    r = ConsistentHashRing()
    for n in nodes:
        r.add_node(n)
    return r


class TestRingBasics(unittest.TestCase):

    def test_empty_ring_raises(self):
        with self.assertRaises(RuntimeError):
            ConsistentHashRing().get_node("user:1")

    def test_ring_size_is_vnodes_times_nodes(self):
        self.assertEqual(len(_ring()), 3 * VIRTUAL_NODES)

    def test_deterministic(self):
        r = _ring()
        self.assertEqual(r.get_node("user:123:velocity"), r.get_node("user:123:velocity"))

    def test_single_node_serves_all(self):
        r = _ring(("only:6379",))
        for i in range(100):
            self.assertEqual(r.get_node(f"user:{i}"), "only:6379")

    def test_remove_node_updates_membership(self):
        r = _ring()
        r.remove_node("node2:6379")
        self.assertEqual(len(r), 2 * VIRTUAL_NODES)
        self.assertNotIn("node2:6379", r.physical_nodes)


class TestRingDistribution(unittest.TestCase):

    def test_balance_within_tolerance(self):
        r = _ring()
        counts = Counter(r.get_node(f"user:{i}") for i in range(30000))
        pct = {k: v / 30000 * 100 for k, v in counts.items()}
        imbalance = max(pct.values()) - min(pct.values())
        self.assertLess(imbalance, 12.0,
                        f"imbalance {imbalance:.1f}% too high for 150 vnodes")

    def test_adding_node_remaps_minimal_fraction(self):
        r = _ring()
        before = {f"user:{i}": r.get_node(f"user:{i}") for i in range(10000)}
        r.add_node("node4:6379")
        moved = sum(1 for k in before if before[k] != r.get_node(k))
        pct = moved / 10000 * 100
        self.assertTrue(15 < pct < 40,
                        f"remap {pct:.1f}% is not consistent-hashing-like "
                        f"(modulo routing would remap ~75%+)")


class TestRingParity(unittest.TestCase):
    """
    Pins exact (key -> node) assignments and raw hash values in the shared
    fixture. RingParityTest.java asserts the SAME fixture, so any drift on
    either side fails one of the two tests.
    """

    @unittest.skipUnless(os.path.exists(_FIXTURE), "parity fixture missing")
    def test_matches_fixture(self):
        with open(_FIXTURE) as f:
            fx = json.load(f)
        r = ConsistentHashRing(vnodes_per_node=fx["vnodes_per_node"])
        for n in fx["nodes"]:
            r.add_node(n)
        for key, expected_node in fx["assignments"].items():
            self.assertEqual(r.get_node(key), expected_node,
                             f"assignment drift for key {key!r}")
        for key, expected_hash in fx["hash_samples"].items():
            self.assertEqual(hash_key(key), expected_hash,
                             f"hash drift for key {key!r}")


if __name__ == "__main__":
    unittest.main()
