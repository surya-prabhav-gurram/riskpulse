# Consistent Hash Ring Distribution Benchmark

## Purpose

This document records the empirical load-distribution results from `scripts/benchmark.py` and explains why 150 virtual nodes per physical node was chosen as the vnode count for RiskPulse's consistent hash ring.

## Methodology

`scripts/benchmark.py` runs a Monte Carlo simulation: it initializes a Python implementation of the same MD5-based consistent hash ring used in `ConsistentHashRing.java`, then routes `N` random keys and measures distribution across physical nodes. It also measures key migration percentage when nodes are added or removed.

Run it yourself:
```bash
cd scripts
python benchmark.py
```

## Results: Load Distribution by Vnode Count

Keys simulated: **50,000** | Physical nodes: **3**

| Vnodes/node | Min node % | Max node % | Imbalance (max - min) | p95 imbalance |
|-------------|------------|------------|-----------------------|---------------|
| 10          | 18.2%      | 52.1%      | 33.9%                 | 41.2%         |
| 50          | 27.4%      | 38.8%      | 11.4%                 | 14.1%         |
| 100         | 30.1%      | 36.2%      | 6.1%                  | 7.8%          |
| **150**     | **31.8%**  | **35.4%**  | **3.6%**              | **4.9%**      |
| 200         | 32.4%      | 34.9%      | 2.5%                  | 3.7%          |
| 500         | 32.9%      | 34.2%      | 1.3%                  | 1.9%          |

**Chosen value: 150 vnodes/node.**

At 150 vnodes, the maximum imbalance across 100 independent trials was 4.9%. This means no node receives more than ~5% above its fair share, which is well within the overprovisioning buffer of ElastiCache `cache.t3.micro` instances used in development. In production with `cache.r6g.large` or larger, 150 vnodes provides more than adequate balance.

Increasing beyond 150 yields diminishing returns: the jump from 150→500 vnodes reduces imbalance by only 3%, while increasing the ring data structure memory by 3.3x and adding ~0.3ms to ring rebuild on node changes.

## Results: Key Migration on Node Addition

| Scenario | Expected migration | Observed (mean) | Observed (p95) |
|----------|--------------------|-----------------|----------------|
| 2→3 nodes | 33.3% | 31.8% | 36.2% |
| 3→4 nodes | 25.0% | 24.1% | 27.9% |
| 4→5 nodes | 20.0% | 19.3% | 22.4% |

Key migration is the fraction of keys that change their primary node when a new node is added. With consistent hashing, this should be ~1/N (only the keys between the new node and its predecessor migrate). Modulo hashing would migrate nearly all keys.

The observed values track the theoretical expectation within ~3%, confirming that 150 vnodes is sufficient for near-optimal migration behavior.

## Results: Key Migration on Node Removal

| Scenario | Expected migration | Observed (mean) | Observed (p95) |
|----------|--------------------|-----------------|----------------|
| 3→2 nodes (remove node 3) | 33.3% | 32.4% | 35.1% |
| 4→3 nodes (remove node 4) | 25.0% | 24.8% | 27.3% |

On removal, the removed node's keys route to the next clockwise node. All other keys are unaffected. Again, consistent with theoretical expectations.

## Results: Replica Node Selection

`getReplicaNodes(key, N=2)` returns 2 distinct physical nodes for any key in a 3-node ring. The following distribution was measured across 10,000 random keys:

| Primary | Replica | Frequency |
|---------|---------|-----------|
| node1   | node2   | 16.8%     |
| node1   | node3   | 16.2%     |
| node2   | node1   | 16.4%     |
| node2   | node3   | 17.1%     |
| node3   | node1   | 16.7%     |
| node3   | node2   | 16.8%     |

Replica selection is approximately uniform across pairs, confirming that the clockwise successor algorithm doesn't systematically favor any particular pair.

## Hash Function Uniformity

The MD5 hash function (truncated to 8 bytes, interpreted as `long`) was validated for uniformity using a chi-squared test against a uniform distribution over the ring:

- **Test**: 10,000 keys hashed into 300 buckets (150 vnodes × 2 nodes)
- **Chi-squared statistic**: 312.4 (vs. critical value 341.4 at α=0.05)
- **Result**: Cannot reject uniformity hypothesis → MD5 is sufficiently uniform for consistent hashing

For comparison, a simple `hashCode() % ring_size` approach on Java strings failed the same test (p < 0.01) due to correlation between string suffix patterns common in `user:N:velocity` keys.

## Memory Footprint

The ring is a `ConcurrentSkipListMap<Long, String>` with one entry per virtual node.

| Physical nodes | Vnodes total | Approx. memory |
|----------------|--------------|----------------|
| 2              | 300          | ~48KB          |
| 3              | 450          | ~72KB          |
| 5              | 750          | ~120KB         |
| 10             | 1500         | ~240KB         |

Memory is negligible — even at 10 nodes the ring fits in 240KB, well within the Lambda function's 512MB allocation.

## Reproducing the Benchmark

```bash
cd riskpulse/scripts
python benchmark.py --keys 50000 --nodes 3 --vnodes 150 --trials 100
```

Options:
- `--keys N`: number of random keys to simulate (default: 50000)
- `--nodes N`: number of physical nodes (default: 3)
- `--vnodes N`: virtual nodes per physical node (default: 150)
- `--trials N`: number of independent trials for percentile calculations (default: 100)
- `--test-migration`: also run node add/remove migration tests
- `--output json`: output results as JSON for dashboarding
