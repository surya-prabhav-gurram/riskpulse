#!/usr/bin/env python3
"""
benchmark.py
============
Empirical load-distribution benchmark for the RiskPulse consistent hash ring.

Implements the same MD5-based ring algorithm as ConsistentHashRing.java in Python,
then measures:
  1. Key distribution across physical nodes (balance metric)
  2. Key migration percentage when nodes are added or removed
  3. Replica pair distribution for N=2 replication
  4. Hash function uniformity (chi-squared test)

Results are documented in docs/BENCHMARK.md.

Usage:
  python benchmark.py                     # default: 50k keys, 3 nodes, 150 vnodes
  python benchmark.py --keys 100000 --nodes 4 --vnodes 200
  python benchmark.py --test-migration    # also run add/remove migration tests
  python benchmark.py --output json       # emit JSON for dashboarding

This script has no external dependencies -- stdlib only (hashlib, argparse, json, math).
"""

import argparse
import hashlib
import json
import math
import random
import string
import sys
import time
from collections import defaultdict


class ConsistentHashRing:
    """
    Python mirror of ConsistentHashRing.java.
    Uses the identical MD5-based hash with 8-byte truncation so benchmark
    results are directly comparable to the Java implementation's behavior.
    """

    def __init__(self, vnodes_per_node: int = 150):
        self.vnodes_per_node = vnodes_per_node
        self.ring: dict[int, str] = {}          # ring_position -> node_endpoint
        self.sorted_positions: list[int] = []   # sorted for ceiling lookup
        self.physical_nodes: list[str] = []

    def add_node(self, endpoint: str) -> None:
        self.physical_nodes.append(endpoint)
        for i in range(self.vnodes_per_node):
            pos = self._hash(f"{endpoint}#vnode{i}")
            self.ring[pos] = endpoint
        self.sorted_positions = sorted(self.ring.keys())

    def remove_node(self, endpoint: str) -> None:
        self.physical_nodes.remove(endpoint)
        for i in range(self.vnodes_per_node):
            pos = self._hash(f"{endpoint}#vnode{i}")
            self.ring.pop(pos, None)
        self.sorted_positions = sorted(self.ring.keys())

    def get_node(self, key: str) -> str:
        if not self.ring:
            raise RuntimeError("Ring is empty")
        pos = self._hash(key)
        # Binary search for ceiling entry
        idx = self._bisect_left(pos)
        if idx == len(self.sorted_positions):
            idx = 0  # wrap around
        return self.ring[self.sorted_positions[idx]]

    def get_replica_nodes(self, key: str, n: int = 2) -> list[str]:
        if not self.ring:
            raise RuntimeError("Ring is empty")
        pos = self._hash(key)
        idx = self._bisect_left(pos)
        replicas = []
        seen = set()
        checked = 0
        total = len(self.sorted_positions)
        while len(replicas) < n and checked < total:
            node = self.ring[self.sorted_positions[idx % total]]
            if node not in seen:
                replicas.append(node)
                seen.add(node)
            idx += 1
            checked += 1
        return replicas

    def _hash(self, key: str) -> int:
        digest = hashlib.md5(key.encode("utf-8")).digest()
        h = 0
        for i in range(8):
            h = (h << 8) | digest[i]
        # Convert unsigned to signed long (Java long is signed 64-bit)
        if h >= (1 << 63):
            h -= (1 << 64)
        return h

    def _bisect_left(self, pos: int) -> int:
        lo, hi = 0, len(self.sorted_positions)
        while lo < hi:
            mid = (lo + hi) // 2
            if self.sorted_positions[mid] < pos:
                lo = mid + 1
            else:
                hi = mid
        return lo

    @property
    def size(self) -> int:
        return len(self.ring)


def random_key() -> str:
    user_id = random.randint(1, 1_000_000)
    suffix = random.choice(["velocity", "devices", "baseline", "session"])
    return f"user:{user_id}:{suffix}"


def measure_distribution(ring: ConsistentHashRing, num_keys: int) -> dict[str, float]:
    """Route num_keys random keys and return percentage distribution per node."""
    counts: dict[str, int] = defaultdict(int)
    for _ in range(num_keys):
        node = ring.get_node(random_key())
        counts[node] += 1
    return {node: count / num_keys * 100 for node, count in counts.items()}


def measure_migration(num_nodes_before: int, new_node: str, num_keys: int, vnodes: int) -> float:
    """Return % of keys that change node when new_node is added."""
    ring = ConsistentHashRing(vnodes_per_node=vnodes)
    for i in range(num_nodes_before):
        ring.add_node(f"node{i+1}:6379")

    keys = [random_key() for _ in range(num_keys)]
    before = {k: ring.get_node(k) for k in keys}

    ring.add_node(new_node)
    after = {k: ring.get_node(k) for k in keys}

    changed = sum(1 for k in keys if before[k] != after[k])
    return changed / num_keys * 100


def run_vnode_sweep(num_keys: int, num_nodes: int, vnode_counts: list[int], trials: int) -> list[dict]:
    """Test different vnode counts and return distribution results."""
    results = []
    for vnodes in vnode_counts:
        imbalances = []
        for _ in range(trials):
            ring = ConsistentHashRing(vnodes_per_node=vnodes)
            for i in range(num_nodes):
                ring.add_node(f"node{i+1}:6379")
            dist = measure_distribution(ring, num_keys)
            imbalances.append(max(dist.values()) - min(dist.values()))

        results.append({
            "vnodes": vnodes,
            "mean_imbalance": sum(imbalances) / len(imbalances),
            "p95_imbalance": sorted(imbalances)[int(0.95 * len(imbalances))],
            "min_imbalance": min(imbalances),
            "max_imbalance": max(imbalances),
        })
        print(f"  vnodes={vnodes:4d}: mean_imbalance={results[-1]['mean_imbalance']:.2f}%  "
              f"p95={results[-1]['p95_imbalance']:.2f}%")
    return results


def run_migration_tests(num_keys: int, vnodes: int) -> list[dict]:
    """Test key migration % across node count transitions."""
    results = []
    scenarios = [
        (2, "node3:6379", "2->3 nodes"),
        (3, "node4:6379", "3->4 nodes"),
        (4, "node5:6379", "4->5 nodes"),
    ]
    for before, new_node, label in scenarios:
        pct = measure_migration(before, new_node, num_keys, vnodes)
        expected = 1.0 / (before + 1) * 100
        results.append({
            "scenario": label,
            "expected_migration_pct": round(expected, 1),
            "observed_migration_pct": round(pct, 1),
        })
        print(f"  {label}: expected={expected:.1f}%  observed={pct:.1f}%")
    return results


def run_replica_distribution(num_keys: int, vnodes: int, num_nodes: int) -> dict:
    """Measure pair distribution for N=2 replication."""
    ring = ConsistentHashRing(vnodes_per_node=vnodes)
    for i in range(num_nodes):
        ring.add_node(f"node{i+1}:6379")

    pair_counts: dict[str, int] = defaultdict(int)
    for _ in range(num_keys):
        replicas = ring.get_replica_nodes(random_key(), n=2)
        if len(replicas) >= 2:
            pair_counts[f"{replicas[0]}->{replicas[1]}"] += 1

    return {pair: count / num_keys * 100 for pair, count in pair_counts.items()}


def chi_squared_uniformity(num_keys: int, num_buckets: int = 64) -> dict:
    """
    Chi-squared test of the HASH FUNCTION's uniformity.

    IMPORTANT — what this does and does not test:
      This bins raw hash(key) values into `num_buckets` equal-width buckets
      across the full 64-bit signed ring space and checks that keys fall
      uniformly across buckets. That isolates the quality of the MD5-based
      hash itself.

      It deliberately does NOT route keys through the ring and count
      physical-node ownership: a real ring with a finite number of vnodes has
      structural imbalance (a few percent) that is expected and unrelated to
      hash uniformity. Measuring node-ownership counts against an equal
      expectation conflates the two and, at tens of thousands of keys, makes
      chi-squared explode and always "fail". Bucketing the raw hash is the
      correct uniformity test. Ring balance is reported separately in [1].
    """
    ring = ConsistentHashRing()  # only need its _hash()
    # 64-bit signed space the ring positions live in.
    lo, hi = -(1 << 63), (1 << 63)
    span = hi - lo
    bucket_width = span // num_buckets

    bucket_counts = [0] * num_buckets
    for _ in range(num_keys):
        h = ring._hash(random_key())
        idx = (h - lo) // bucket_width
        if idx >= num_buckets:  # guard the top edge
            idx = num_buckets - 1
        bucket_counts[idx] += 1

    expected_per_bucket = num_keys / num_buckets
    chi_sq = sum(
        (count - expected_per_bucket) ** 2 / expected_per_bucket
        for count in bucket_counts
    )
    df = num_buckets - 1
    # Critical value at alpha=0.05. For large df, use the Wilson–Hilferty
    # normal approximation rather than a hard-coded table.
    critical = _chi2_critical_005(df)

    return {
        "buckets": num_buckets,
        "chi_squared": round(chi_sq, 2),
        "degrees_of_freedom": df,
        "critical_value_alpha05": round(critical, 2),
        "uniform": chi_sq < critical,
    }


def _chi2_critical_005(df: int) -> float:
    """
    Approximate the 0.95 quantile of the chi-squared distribution with `df`
    degrees of freedom using the Wilson–Hilferty transformation. Accurate to
    within ~1% for df >= 1, which is plenty for a uniformity sanity check and
    avoids hard-coding a lookup table.
    """
    z = 1.6448536269514722  # 0.95 quantile of the standard normal
    term = 1.0 - 2.0 / (9.0 * df) + z * math.sqrt(2.0 / (9.0 * df))
    return df * term ** 3


def main():
    parser = argparse.ArgumentParser(description="RiskPulse consistent hash ring benchmark")
    parser.add_argument("--keys", type=int, default=50_000, help="Keys to simulate")
    parser.add_argument("--nodes", type=int, default=3, help="Physical nodes")
    parser.add_argument("--vnodes", type=int, default=150, help="Virtual nodes per physical node")
    parser.add_argument("--trials", type=int, default=20, help="Trials for percentile stats")
    parser.add_argument("--test-migration", action="store_true", help="Run migration tests")
    parser.add_argument("--sweep", action="store_true", help="Sweep vnode counts (10,50,100,150,200,500)")
    parser.add_argument("--output", choices=["text", "json"], default="text")
    args = parser.parse_args()

    random.seed(42)
    all_results = {}

    print(f"\n=== RiskPulse Consistent Hash Ring Benchmark ===")
    print(f"Keys: {args.keys:,}  |  Nodes: {args.nodes}  |  Vnodes: {args.vnodes}  |  Trials: {args.trials}\n")

    # 1. Distribution at chosen vnode count
    print("[1] Load distribution (chosen vnode count):")
    ring = ConsistentHashRing(vnodes_per_node=args.vnodes)
    for i in range(args.nodes):
        ring.add_node(f"node{i+1}:6379")

    dist = measure_distribution(ring, args.keys)
    imbalance = max(dist.values()) - min(dist.values())
    for node, pct in sorted(dist.items()):
        print(f"  {node}: {pct:.2f}%")
    print(f"  Imbalance (max-min): {imbalance:.2f}%")
    all_results["distribution"] = dist
    all_results["imbalance_pct"] = round(imbalance, 2)

    # 2. Vnode sweep (optional)
    if args.sweep:
        print("\n[2] Vnode count sweep:")
        sweep_results = run_vnode_sweep(
            args.keys, args.nodes,
            [10, 50, 100, 150, 200, 500],
            args.trials
        )
        all_results["vnode_sweep"] = sweep_results

    # 3. Migration tests (optional)
    if args.test_migration:
        print("\n[3] Key migration on node addition:")
        migration_results = run_migration_tests(args.keys, args.vnodes)
        all_results["migration"] = migration_results

    # 4. Replica distribution
    print("\n[4] Replica pair distribution (N=2):")
    replica_dist = run_replica_distribution(args.keys, args.vnodes, args.nodes)
    for pair, pct in sorted(replica_dist.items()):
        print(f"  {pair}: {pct:.1f}%")
    all_results["replica_distribution"] = replica_dist

    # 5. Chi-squared uniformity (of the hash function itself)
    print("\n[5] Hash uniformity (chi-squared test):")
    chi = chi_squared_uniformity(args.keys, num_buckets=64)
    result_label = "PASS (uniform)" if chi["uniform"] else "FAIL (not uniform)"
    print(f"  chi^2={chi['chi_squared']}  df={chi['degrees_of_freedom']}  "
          f"critical={chi['critical_value_alpha05']}  => {result_label}")
    all_results["chi_squared"] = chi

    print(f"\nRing size: {ring.size} virtual nodes ({args.nodes} physical × {args.vnodes} vnodes)")

    if args.output == "json":
        print("\n--- JSON Output ---")
        print(json.dumps(all_results, indent=2))


if __name__ == "__main__":
    main()
