# RiskPulse Architecture

## Overview

RiskPulse scores each payment transaction (card swipe, login, transfer) for fraud risk in real time, within the authorization window (~50ms). A streaming pipeline maintains real-time velocity counters; a daily batch pipeline builds per-user behavioral baselines.

```
Transaction events (POS, web, mobile)
  -> API Gateway (HTTP API) -> Lambda (ingest, Python)
       -> Kinesis Data Streams (txn-events)
            -> Lambda (streaming consumer, Python)
                 -> shard-router-layer.jar (Java Lambda Layer)
                      -> ConsistentHashRing (vnodes) -> ElastiCache Redis shards
                           (velocity counters, device fingerprints, session state)
                      -> WriteAheadLog -> DynamoDB (WAL table)
                      -> ReplicationManager (N=2 quorum)

Batch side:
  Kinesis -> Kinesis Firehose -> S3 (raw txn events, partitioned)
       -> Glue ETL job (PySpark) -> daily user behavior baselines
            -> S3 (feature partitions, Parquet)
            -> DynamoDB (risk_features table, batch-loaded)

Serving / Dashboard:
  CloudFront -> S3 (static ops dashboard) -> API Gateway -> Lambda (score API)
       -> reads velocity counters from ElastiCache (hot)
       -> reads baselines from DynamoDB (warm)
       -> returns risk score 0-100 + decision (allow/review/block)
```

---

## CAP Theorem Decision: CP, Fail-Closed

### The Choice

RiskPulse is a **CP system** (Consistency + Partition Tolerance) on the scoring path. When the ElastiCache shard responsible for a user's velocity counters is unavailable, the score API **fails closed**: it returns `decision=review` rather than attempting to score on incomplete data.

This is the central architectural decision in the system. It is the right choice for fraud, and this document explains why.

### Why Not AP (Availability + Partition Tolerance)?

An AP design would serve the score request even when the velocity store is partitioned — either by returning stale counters from a replica or by substituting zeros ("no velocity data found, must be low risk").

**The problem: zero velocity ≠ low risk.**

A velocity counter of zero is the _most dangerous possible input_ to a fraud model, because it's indistinguishable from:
1. A new user with no history (legitimately low risk), or
2. A user whose shard is temporarily unavailable (exactly the condition being exploited)

Fraudsters actively probe for blind windows. An attacker who knows a payment processor fails open during cache unavailability can deliberately trigger cache pressure, shard failover, or network partitions to open a window for high-velocity fraud bursts. If the system falls back to zero-velocity scoring during that window, every transaction in the burst scores as low risk and gets approved.

**False negative > false positive in fraud.**

- **False positive** (incorrectly flagging a legitimate transaction): The customer is briefly inconvenienced. The transaction goes to manual review. The merchant loses a sale temporarily. This is recoverable.
- **False negative** (incorrectly approving a fraudulent transaction): The money leaves the account. Card-not-present fraud has a 0–30% recovery rate. The merchant eats a chargeback. The cardholder is harmed. This is often unrecoverable.

The asymmetry is stark. We would rather review ten legitimate transactions than approve one fraudulent one on missing signal.

### What "Fail-Closed" Means in Practice

```
GET /score/{user_id}?amount=499.99&device_id=device-abc

# If velocity shard is reachable:
{
  "user_id": "123",
  "score": 42,
  "decision": "review",
  "reasons": ["amount_above_baseline", "elevated_txn_velocity"],
  ...
}

# If velocity shard is partitioned:
{
  "user_id": "123",
  "score": null,
  "decision": "review",
  "reason": "velocity_unavailable",
  "detail": "Could not reach velocity store; routing to manual review per fail-closed policy."
}
```

The score is `null` — we don't fabricate a number from partial data. The decision is `review` — not `block` (too aggressive, could deny all transactions during an outage) and not `allow` (unsafe). Manual review queues absorb the traffic during the shard-recovery window.

### Why `review` and Not `block` on Unavailability?

`block` during a full shard outage would deny all transactions for affected users — possibly for minutes while ElastiCache recovers or failover completes. That's a significant business impact. `review` routes to human analysts who can approve clearly legitimate transactions quickly while flagging suspicious ones.

The latency SLA for manual review (seconds to minutes) is acceptable for the duration of a cache failure event, which triggers PagerDuty (via the `riskpulse-score-latency-p99` CloudWatch alarm) and is expected to resolve within minutes.

### N=2 Replication Reduces Fail-Closed Frequency

The ReplicationManager writes each velocity counter update to the primary shard **and** one clockwise successor on the consistent hash ring. This means:

- A single shard failure does **not** trigger fail-closed for its users — the replica shard still has current counters.
- Two simultaneous shard failures affecting the same key range would trigger fail-closed.
- N=3 replication would tolerate two failures but would increase write latency by ~50% (additional parallel write); unacceptable given the <10ms velocity-write budget.

N=2 is the right tradeoff for ElastiCache with Multi-AZ enabled (where a single node failure triggers automatic failover within ~30 seconds — within which N=2 replication keeps us serving).

---

## Java Lambda Layer: `shard-router-layer.jar`

### Why a Lambda Layer?

The shard router (ConsistentHashRing + ReplicationManager + WriteAheadLog) is a fat JAR (~15MB) that needs to be available to both the streaming consumer Lambda and the score API Lambda. Lambda Layers are the standard mechanism for sharing dependencies across functions.

### Cold Start Tradeoffs

| Factor | Impact | Mitigation |
|--------|--------|------------|
| JAR size (~15MB) | +200–400ms cold start | Keep layer slim; only include riskpulse + jedis + aws-sdk-dynamodb |
| JVM startup | +300–800ms cold start | Provision Concurrency on score_api Lambda (keeps JVM warm) |
| JedisPool initialization | +100ms per cold start | Module-level singleton; reused across warm invocations |
| Full cold start budget | ~600–1200ms | Acceptable — cold starts are <1% of invocations with provisioned concurrency |

**Warm invocations** (>99% of traffic): the JVM is already running, JedisPool is initialized, ring is populated. Velocity reads from Redis take ~1–3ms; the full score API response is <10ms. The 50ms auth-window budget is met with room to spare.

### Layer Versioning

The layer ARN is passed to CDK as a CloudFormation parameter (`ShardRouterLayerArn`). This decouples the Lambda deployment lifecycle from the Java build lifecycle:

- Java changes: `scripts/build.sh` → new layer version → update CDK parameter → `cdk deploy`
- Python Lambda changes: `cdk deploy` (no Java rebuild needed)
- Infrastructure changes: `cdk deploy` (no Java rebuild needed)

A `latest` alias would create a hidden dependency — a Java layer publish could break Lambda without a CDK deploy. Explicit versioned ARNs make the dependency visible.

### Layer Size Limit

AWS Lambda layers have a 250MB unzipped size limit. The shard-router fat JAR is ~15MB — well within budget. If the JAR grows (additional AWS SDK clients, new dependencies), the maven-shade-plugin's `filters` section excludes signatures (META-INF/\*.SF etc.) and duplicate service files, keeping the JAR minimal.

---

## Consistent Hashing: Ring Design

See [BENCHMARK.md](./BENCHMARK.md) for empirical distribution results.

### Virtual Nodes

Each physical ElastiCache shard node appears at 150 positions on the ring. The `ConsistentHashRingTest.testLoadDistribution()` test verifies that 10,000 keys distribute within ±10% of perfect balance across 3 nodes.

Without virtual nodes, a 3-node ring with keys hashing into a non-uniform distribution could put 60% of load on one node and 20% on each other. With 150 vnodes, the expected imbalance is <5%.

### Hash Function

MD5 is used for its uniform distribution across output space. This is **not** a security use — MD5 is broken for cryptographic purposes but produces excellent uniformly distributed hashes for ring placement. The first 8 bytes of the 16-byte MD5 digest are interpreted as a `long`, giving 2^64 ring positions.

The Python `VelocityWriter._get_node()` uses the same MD5 approach, ensuring the Python streaming consumer and Java layer route to the same node for a given key.

---

## Scoring Model

The scoring function in `score_api/handler.py` is a rule-based heuristic. In production, replace with:

1. **Gradient-boosted classifier** (XGBoost/LightGBM) trained on labeled fraud/legitimate transactions, served via SageMaker Endpoint or embedded in the Lambda as a model file.
2. **Feature vector**: velocity features (from Redis) + baseline features (from DynamoDB) + transaction-level features (amount, merchant category, location) + contextual features (time-of-day, day-of-week).
3. **Calibrated probability output**: the 0–100 score should be a calibrated probability of fraud, not raw model output.

The thresholds (30/70) are configurable via environment variables. Production thresholds are set by the risk team based on false-positive tolerance at each decision level.

---

## Kinesis Partition Key Design

The ingest Lambda uses `user_id` as the Kinesis partition key. This means all events for a given user land on the same shard **in order**. This is important for velocity counters: if events for user 123 arrive on multiple shards concurrently, the INCR operations on `user:123:txn_count_5m` could race. Pinning to a shard serializes them.

Tradeoff: a single high-velocity user (or a burst fraud event with many transactions for one user) could hot-spot a Kinesis shard. The stream is provisioned with 2 shards (1MB/s each); the Kinesis Firehose fan-out is separate and does not compete. If hot-spotting becomes an issue, switch to a composite partition key: `hash(user_id) + random_suffix` for the Firehose path, keeping `user_id` only for the streaming consumer path.

---

## DynamoDB Table Design

### WAL Table (`riskpulse-wal`)

| Attribute | Type | Purpose |
|-----------|------|---------|
| `lsn` | String (PK) | Log sequence number (zero-padded epoch ms + counter) |
| `key` | String | Redis feature key being written |
| `fields` | String (JSON) | Feature data payload |
| `status` | String | PENDING / COMMITTED / FAILED |
| `timestamp` | String (ISO-8601) | Write time (used in GSI sort key) |
| `node_endpoint` | String | Target ElastiCache shard |
| `retry_count` | Number | Incremented by recovery thread |
| `expires_at` | Number (TTL) | Auto-delete after 7 days |

The GSI `status-timestamp-index` allows the recovery thread to query PENDING entries without a full scan. In the current implementation, scan is used for simplicity; in production, switch to `Query` on the GSI.

### Risk Features Table (`riskpulse-risk-features`)

| Attribute | Type | Purpose |
|-----------|------|---------|
| `user_id` | String (PK) | User identifier |
| `avg_txn_amount` | String | 30-day average transaction amount |
| `typical_device_count` | Number | Distinct devices in 30 days |
| `txn_count_30d` | Number | Total transactions in 30 days |
| `run_date` | String | Baseline computation date |
| `expires_at` | Number (TTL) | Auto-delete 37 days after run_date |

String type for `avg_txn_amount` preserves decimal precision without floating-point rounding.

---

## Monitoring and Alerting

Four CloudWatch alarms are provisioned:

| Alarm | Threshold | Meaning |
|-------|-----------|---------|
| `riskpulse-streaming-failures` | >10 batch failures / 5 min | Velocity counter pipeline degraded |
| `riskpulse-score-latency-p99` | >40ms p99 | Approaching 50ms auth-window budget |
| `riskpulse-wal-pending-high` | >100 pending entries | Redis recovery may be lagging |
| `riskpulse-block-rate-spike` | >20% block rate / 10 min | Possible false-positive wave or model bug |

All alarms publish to the `riskpulse-alerts` SNS topic. Subscribe an email address or PagerDuty endpoint via the console or CDK after initial deploy.

The ops dashboard (served via CloudFront → S3) shows:
- Live score distribution (allow / review / block percentages)
- Ring rebalance status (physical nodes, vnode counts)
- WAL pending count over time
- Block rate trend over time
