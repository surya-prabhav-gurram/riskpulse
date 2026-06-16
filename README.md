# RiskPulse — Real-Time Fraud Risk Scoring Platform

[![CI](https://github.com/surya-prabhav-gurram/riskpulse/actions/workflows/ci.yml/badge.svg)](https://github.com/surya-prabhav-gurram/riskpulse/actions/workflows/ci.yml)

RiskPulse scores each transaction (card swipe, login, transfer) for fraud risk in real time, feeding a decision API a payment gateway calls inside the authorization window (~50 ms budget). A batch pipeline builds daily per-user behavioral baselines. It runs end to end on a laptop with no AWS account (`make local`) and deploys to AWS via CDK.

The interesting parts of this system are not the happy path — they're what it does when a signal is missing or a shard is down. The four decisions below are the ones worth reading; each is implemented and tested, not just asserted.

### 1. Fail-closed on the risk path (CAP: choose CP)

When the velocity store for a user is unreachable, the score API does **not** assume "no data = low risk" and approve. It returns `decision: "review"` with `reason: "velocity_unavailable"` and routes to manual review. A missing signal on a fraud path is itself a risk signal — a false positive is recoverable, a false negative means the money is gone. Cache downtime becomes an alertable review-rate spike rather than a silent fraud-loss window. (See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) → CAP decision.)

### 2. Consistent-hash sharding with cross-language parity

Shard routing uses a virtual-node consistent hash ring (150 vnodes/node), so adding or removing a Redis shard remaps only ~1/N of keys instead of nearly all of them (measured: ~25% remap on a node add, not ~75%+). The ring is implemented **twice** — in Java (`ConsistentHashRing.java`, the shard-router Lambda layer) and in Python (`consistent_hash_ring.py`, the streaming + scoring hot path, which avoids JVM startup). Because both must route a user to the *same* shard or velocity counters would split across nodes, a shared fixture (`router/src/test/resources/ring_parity_fixture.json`) is asserted by **both** `RingParityTest.java` and `test_consistent_hash_ring.py`: identical hash values and identical key→node assignments. If either implementation drifts on hashing, vnode layout, or lookup, one of the two test suites fails.

### 3. Durability via a write-ahead log, latency via Redis (WAL-on-failure)

The streaming consumer writes velocity counters straight to ElastiCache for speed. A velocity write that **fails** (shard unreachable) is recorded to a DynamoDB-backed write-ahead log before the error propagates, then the record is returned in `batchItemFailures` so Kinesis redelivers it. The success path (>99% of events) touches no DynamoDB and adds zero latency; the WAL is the durable failure ledger that survives process death (a Lambda OOM/timeout would otherwise lose the in-memory retry list). Kinesis provides redelivery; the WAL provides durability across both. The Java layer (`WriteAheadLog.java`, `ReplicationManager.java`) implements the full `PENDING → replicate (N=2) → COMMITTED` path with background recovery, sharing the same DynamoDB table and schema as the Python WAL.

### 4. Pluggable scoring behind a stable interface

Scoring sits behind a small `Scorer` interface (`scoring.py`) returning a `ScoreResult` with `score`, `decision`, `reasons`, and `model_version`. The default `HeuristicScorer` is transparent and explainable; a model-backed scorer drops in by implementing `Scorer` and setting the `SCORER` env var, with **no handler change**. No ML runtime is imported into the auth-path Lambda by default — a deliberate choice, since hundreds of ms of cold start and a heavy dependency are a poor trade inside a 50 ms budget. The production pattern is a lightweight in-process model (coefficients loaded as data) or a separately-scaled inference service; both fit the same seam.

## Architecture

```
Transaction events (POS, web, mobile)
  -> API Gateway (HTTP API) -> Lambda (ingest, Python)
       -> Kinesis Data Streams (txn-events)            [durable, replayable buffer]
            -> Lambda (streaming consumer, Python)
                 -> ConsistentHashRing (Python vnodes) -> ElastiCache Redis shards
                 |      (velocity counters, device fingerprints, session state)
                 -> on write failure: WriteAheadLog -> DynamoDB (WAL table)
                        then record returned in batchItemFailures (Kinesis redelivers)

  Java shard-router Lambda layer (router/, packaged JAR): reference implementation
  of the durable write path -- ConsistentHashRing + WriteAheadLog (PENDING ->
  COMMITTED) + ReplicationManager (N=2 quorum), sharing the WAL table + schema and
  ring algorithm with the Python hot path (parity-tested).

Batch side:
  Kinesis -> Kinesis Firehose -> S3 (raw txn events, partitioned)
       -> Glue ETL job (PySpark) -> daily user behavior baselines
            -> S3 (feature partitions, Parquet)
            -> DynamoDB (risk_features table, batch-loaded)

Serving / Dashboard:
  CloudFront -> S3 (static ops dashboard) -> API Gateway -> Lambda (score API)
       -> reads velocity counters from ElastiCache (hot path, <5ms)   [fail-closed]
       -> reads baselines from DynamoDB (warm path, <10ms)            [miss tolerated]
       -> pluggable Scorer -> risk score 0-100 + decision (allow/review/block)
```

**Key design decisions**: see [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full CAP theorem tradeoff (CP, fail-closed), the Java Lambda Layer versioning strategy, cross-language ring parity, and DynamoDB schema design.

## Repository Layout

```
riskpulse/
  router/                       Java consistent-hash shard router (Maven)
    src/main/java/com/riskpulse/
      ConsistentHashRing.java   Virtual-node ring with ConcurrentSkipListMap
      ReplicationManager.java   N=2 parallel replica writes with Jedis pipelines
      WriteAheadLog.java        DynamoDB-backed WAL with background recovery
      ShardRouterFactory.java   Entry point / Lambda Layer API
    src/test/java/com/riskpulse/
      ConsistentHashRingTest.java
      ReplicationManagerTest.java
      RingParityTest.java       Asserts Java ring == Python ring via shared fixture
    src/test/resources/
      ring_parity_fixture.json  Shared key->node + hash fixture (Python-generated)
    pom.xml                     maven-shade-plugin fat JAR build

  lambda/
    ingest/                     POST /events -> Kinesis put_record
      handler.py
      requirements.txt
    streaming/                  Kinesis consumer -> velocity counter writes
      handler.py                constructs the WAL and passes it to VelocityWriter
      velocity_writer.py        Python Redis client; WAL-on-failure durability
      consistent_hash_ring.py   Python port of the Java ring (parity-tested)
      wal.py                    DynamoDB WAL (shared schema with Java WriteAheadLog)
      requirements.txt
    score_api/                  GET /score/{user_id} + GET /health
      handler.py                velocity (Redis, fail-closed) + baseline (DynamoDB)
      scoring.py                Scorer interface + HeuristicScorer (default)
      velocity_writer.py
      consistent_hash_ring.py
      wal.py
      requirements.txt
    wal_monitor/                Scheduled Lambda -> emits WalPendingCount metric
      handler.py
      requirements.txt
    tests/
      test_score_api.py         Handler tests (mock Redis + Kinesis + DynamoDB)
      test_scoring.py           Scorer rules, decision bands, model_version, selection
      test_consistent_hash_ring.py  Ring balance, minimal remap, fixture parity
      test_wal.py               WAL-on-failure behavior + schema parity
      test_integration_local.py Real Redis + DynamoDB Local round-trips (skips if absent)

  glue/
    baseline_aggregation_job.py PySpark daily job: per-user spend patterns,
                                 device history -> DynamoDB risk_features table
    test_baseline_job.py        Local PySpark tests for the aggregation logic

  infra/                        AWS CDK (Python)
    app.py                      CDK app entry point; environment-agnostic synth
    riskpulse_stack.py          VPC, ElastiCache, Kinesis, Firehose, Glue, S3,
                                 DynamoDB (WAL + risk_features), Lambda,
                                 API Gateway, CloudFront, EventBridge,
                                 CloudWatch alarms + SNS
    cdk.json
    requirements.txt            aws-cdk-lib pinned for reproducible synth

  dashboard/                    Static ops dashboard (S3 + CloudFront)
    index.html                  Score distribution, ring status, WAL pending,
                                 block-rate; polls /health for live shard status
                                 when config.js (deploy-time) is present

  docs/
    ARCHITECTURE.md             CAP tradeoff, Java layer design, scoring model
    BENCHMARK.md                Consistent-hashing distribution benchmark results

  scripts/
    build.sh                    mvn package -> shard-router-layer.zip
    deploy.sh                   cdk deploy with layer ARN parameter
    benchmark.py                Python consistent-hash ring benchmark
    loadgen.py                  Traffic generator + post-deploy smoke test
    local_init.py               Create local DynamoDB tables (DynamoDB Local)
    local_demo.py               Offline end-to-end scoring demo (no AWS)

  docker-compose.yml            Local Redis + DynamoDB Local for offline dev
  Makefile                      One-command build / test / deploy / local flows
  .github/workflows/ci.yml      CI: Python, integration, Java, Glue, benchmark, cdk synth
```

## Quick Start

### Prerequisites

- Java 11+ and Maven 3.8+
- Python 3.11+
- AWS CLI configured (`aws sts get-caller-identity`)
- Node.js 18+ (for CDK CLI: `npm install -g aws-cdk`)

### 1. Build the Java Lambda Layer

```bash
cd riskpulse
bash scripts/build.sh
```

This produces `build/shard-router-layer.zip`. Upload it to AWS Lambda Layers:

```bash
LAYER_ARN=$(aws lambda publish-layer-version \
  --layer-name riskpulse-shard-router \
  --zip-file fileb://build/shard-router-layer.zip \
  --compatible-runtimes java11 java17 \
  --query 'LayerVersionArn' --output text)
echo "Layer ARN: $LAYER_ARN"
```

### 2. Bootstrap CDK (first time only)

```bash
cd infra
pip install -r requirements.txt
cdk bootstrap
```

### 3. Deploy

```bash
cd riskpulse
bash scripts/deploy.sh --layer-arn "$LAYER_ARN"
```

CDK outputs are written to `build/cdk-outputs.json`. You'll see:
- `EventsApiUrl` — POST transaction events here
- `ScoreApiUrl` — GET risk scores here  
- `DashboardUrl` — CloudFront ops dashboard

### 4. Test the API

```bash
# Ingest a transaction event
EVENTS_URL=$(cat build/cdk-outputs.json | python3 -c "import json,sys; d=json.load(sys.stdin); print(list(d.values())[0]['EventsApiUrl'])")

curl -X POST "${EVENTS_URL}events" \
  -H "Content-Type: application/json" \
  -d '{"user_id":"user-42","amount":149.99,"device_id":"device-abc","merchant_id":"merchant-1"}'

# Score a user
SCORE_URL=$(cat build/cdk-outputs.json | python3 -c "import json,sys; d=json.load(sys.stdin); print(list(d.values())[0]['ScoreApiUrl'])")

curl "${SCORE_URL}score/user-42?amount=149.99&device_id=device-abc"
```

Expected response:
```json
{
  "user_id": "user-42",
  "score": 0,
  "decision": "allow",
  "reasons": [],
  "model_version": "heuristic-v1",
  "velocity": {"txn_count_5m": "1", "txn_sum_5m": "149.99", "distinct_devices_24h": "1"},
  "baseline": {"avg_txn_amount": 50.0, "typical_device_count": 1}
}
```

After several rapid transactions:
```json
{
  "user_id": "user-42",
  "score": 50,
  "decision": "review",
  "reasons": ["elevated_txn_velocity", "amount_above_baseline"],
  "model_version": "heuristic-v1"
}
```

### 5. Run the Benchmark

```bash
cd riskpulse
python scripts/benchmark.py --keys 50000 --nodes 3 --vnodes 150 --test-migration
```

The benchmark reports load distribution, key-migration percentages on node
add/remove, N=2 replica-pair distribution, and a chi-squared uniformity test of
the hash function (expects **PASS**).

### 6. Run Unit Tests

```bash
# Everything (Python + Java) via the Makefile:
make test

# Python handlers + scoring + ring + WAL (no external services needed; redis/boto3 are stubbed):
python -m unittest discover -s lambda/tests -p 'test_*.py' -v
#   or, with pytest installed:
pip install pytest redis boto3 && pytest lambda/tests/

# Java router, including cross-language ring parity (works on any JDK 11+,
# including JDK 21/26 — the tests use a hand-written fake DynamoDB client, not
# Mockito's JVM bytecode instrumentation):
cd router && mvn test

# Glue PySpark aggregation logic:
pip install pyspark pytest boto3 && pytest glue/test_baseline_job.py
```

### 7. Smoke-test a Deployment

After `deploy.sh` writes `build/cdk-outputs.json`:

```bash
make smoke
#   equivalent to:
python scripts/loadgen.py --from-outputs build/cdk-outputs.json --smoke
```

The smoke test hits `/health`, sends a clean transaction (expects `allow`), then
a rapid high-value burst (expects `review`/`block`) and exits non-zero if the
decisions don't match — suitable for CI / post-deploy gating. For demo traffic
to populate the dashboard:

```bash
python scripts/loadgen.py --from-outputs build/cdk-outputs.json --rate 20 --duration 120
```

## Local Development (no AWS account)

Run the scoring pipeline end to end on your laptop against local Redis +
DynamoDB Local. The fastest path is the one-shot target, which installs the
Python deps (`redis`, `boto3`), starts the containers, creates the tables, and
runs the demo:

```bash
make local
```

Or step by step:

```bash
make deps-local            # pip install redis boto3
docker compose up -d       # start Redis (6379) + DynamoDB Local (8000)
make local-init            # create local tables
make local-demo            # seed a baseline, simulate velocity, score traffic
docker compose down        # when finished
```

`local_demo.py` drives the score API handler end to end — the same pluggable
`Scorer` and the same `VelocityWriter` the Lambdas use — including the
fail-closed path when the velocity store is unreachable. It prints
`All local demo checks PASSED` on success.

### Integration tests against the local containers

With the containers up and tables created, run the integration suite, which
asserts the real Redis round-trip and DynamoDB baseline reads (it **skips**
cleanly if the containers aren't reachable, so it's safe in any environment):

```bash
make test-integration
```

### Environment notes / gotchas

- **Virtualenv vs. `python3`:** `make` invokes `python3` from `PATH`. If you use
  a virtualenv, the Makefile auto-prefers `.venv/bin/python3` when a `.venv`
  exists, so `make` works whether or not the venv is "activated". If you instead
  install deps globally, use your platform's Python directly
  (`python3 -m pip install redis boto3`; on externally-managed installs like
  Homebrew, add `--break-system-packages`).
- **Don't paste trailing `# comments` onto a `make` command line.** `make`
  treats the `#` as a target name and stops with
  `No rule to make target '#'`. Run the command without the comment.
- Verify containers are healthy before `local-init`:
  `docker compose ps` should list `riskpulse-redis` and `riskpulse-dynamodb`.

## Score API Reference

### `GET /score/{user_id}`

**Query parameters:**
| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `amount` | float | yes | Transaction amount (USD) |
| `device_id` | string | no | Device fingerprint |

**Response (200):**
```json
{
  "user_id": "string",
  "score": 0-100,
  "decision": "allow | review | block",
  "reasons": ["high_txn_velocity", "amount_far_above_baseline", ...],
  "model_version": "heuristic-v1",
  "velocity": {
    "txn_count_5m": "N",
    "txn_sum_5m": "N.NN",
    "distinct_devices_24h": "N"
  },
  "baseline": {
    "avg_txn_amount": 50.0,
    "typical_device_count": 1
  }
}
```

`model_version` identifies the scorer that produced the decision (default
`heuristic-v1`), so decisions remain auditable as the scoring model evolves. The
scorer is selected by the `SCORER` env var; an unknown value falls back to the
heuristic rather than failing the auth path.

**Fail-closed response (velocity store unavailable):**
```json
{
  "user_id": "string",
  "score": null,
  "decision": "review",
  "reason": "velocity_unavailable",
  "detail": "Could not reach velocity store; routing to manual review per fail-closed policy."
}
```

### `POST /events`

**Request body:**
```json
{
  "user_id": "string",
  "amount": 49.99,
  "device_id": "string",
  "merchant_id": "string",  
  "timestamp": 1700000000   
}
```

**Response (202):**
```json
{
  "status": "queued",
  "sequence_number": "...",
  "shard_id": "shardId-000000000000"
}
```

### `GET /health`

Pings every ElastiCache shard and reports per-node reachability. Returns `200`
when all shards are up, `503` when any shard is unreachable. The ops dashboard
polls this for live shard status.

```json
{
  "status": "healthy",
  "shards": {
    "shard-1.riskpulse.cache.amazonaws.com:6379": true,
    "shard-2.riskpulse.cache.amazonaws.com:6379": true
  }
}
```

## Decision Thresholds

| Score | Decision | Meaning |
|-------|----------|---------|
| 0–29 | allow | Low fraud risk — approve immediately |
| 30–69 | review | Moderate risk — route to manual review or 3DS |
| 70–100 | block | High fraud risk — decline transaction |

Thresholds live in `scoring.py` (`REVIEW_THRESHOLD`, `BLOCK_THRESHOLD`) and are
shared by all scorers via `decide()`.

## Risk Signals (default `HeuristicScorer`)

These are the rules of the default scorer. They are intentionally transparent
and explainable; a different model can be substituted via the `Scorer` interface
(`SCORER` env var) without changing the API or the handler.

| Signal | Threshold | Score Impact |
|--------|-----------|--------------|
| Transaction velocity | >5 txns/5min | +15 |
| Transaction velocity | >10 txns/5min | +35 |
| Amount vs baseline | >2x average | +10 |
| Amount vs baseline | >5x average | +30 |
| Dollar velocity | >10x baseline avg in 5min | +20 |
| Device fanout | >3x typical device count in 24h | +25 |

Score is capped at 100. Every decision carries the `reasons` that fired and the
`model_version`, so it can be audited after the fact.

## Teardown

```bash
bash scripts/deploy.sh --destroy
```

## AWS Coverage

| Service | Usage |
|---------|-------|
| Lambda | Ingest, streaming consumer, score API, WAL monitor |
| API Gateway (HTTP) | Events API + Score API (`/score`, `/health`) |
| Kinesis Data Streams | Transaction event stream (2 shards); durable redelivery buffer |
| Kinesis Firehose | S3 delivery for batch pipeline |
| Glue (PySpark) | Daily baseline aggregation job |
| S3 | Raw events, feature store, dashboard assets |
| DynamoDB | WAL table (+ status GSI) + risk_features table |
| ElastiCache Redis | Velocity counters (hot path) |
| CloudFront | Dashboard CDN + score API edge caching |
| EventBridge | 1-minute schedule for the WAL-monitor Lambda |
| CloudWatch | Alarms: latency, failures, WAL lag, block rate; custom RiskPulse metrics |
| SNS | Alert topic for CloudWatch alarm notifications |
| CDK | All infrastructure as code (environment-agnostic synth) |
| VPC | Lambda → ElastiCache private network |
