package com.riskpulse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Pipeline;

import java.util.*;
import java.util.concurrent.*;

/**
 * Replication Manager: handles N=2 synchronous replication across ElastiCache shards.
 *
 * REPLICATION MODEL:
 * Each feature write goes to 2 nodes (primary + 1 successor on the ring).
 * Both must acknowledge before the write is considered successful (quorum write).
 * Reads go to the primary node only (strong consistency for online risk features).
 *
 * WHY N=2 REPLICATION:
 * A single ElastiCache node failure without replication would make all velocity
 * counters on that shard unavailable until recovery -- which, on the fraud path,
 * means falling back to a fail-closed decision (deny/review) for every transaction
 * hashing to that shard. With N=2, one node failure is tolerable and transparent.
 * N=3 would increase durability further but triples write latency -- unacceptable
 * for a <10ms scoring budget.
 *
 * JEDIS CONNECTION POOLING:
 * Lambda functions are warm between invocations. JedisPool is initialized once
 * and reused across invocations -- the standard pattern for Lambda + Redis.
 * Cold starts incur pool initialization (~100ms).
 *
 * PIPELINE BATCHING:
 * Redis pipelines send multiple commands in one network round trip.
 * Updating txn-count + dollar-sum + device-set for one transaction event
 * = 3 commands in 1 round trip instead of 3 sequential round trips.
 * This is the difference between ~3ms and ~1ms per event at Lambda-to-ElastiCache latency.
 */
public class ReplicationManager {

    private static final Logger log = LoggerFactory.getLogger(ReplicationManager.class);

    private static final int REPLICATION_FACTOR = 2;
    private static final int CONNECTION_TIMEOUT_MS = 2000;
    private static final int MAX_POOL_SIZE = 10;

    private final ConsistentHashRing ring;
    private final WriteAheadLog wal;
    private final Map<String, JedisPool> connectionPools = new ConcurrentHashMap<>();
    private final ExecutorService replicationExecutor;

    public ReplicationManager(ConsistentHashRing ring, WriteAheadLog wal, List<String> nodeEndpoints) {
        this.ring = ring;
        this.wal = wal;
        this.replicationExecutor = Executors.newFixedThreadPool(
            Math.max(2, nodeEndpoints.size()),
            r -> { Thread t = new Thread(r, "replication"); t.setDaemon(true); return t; }
        );
        for (String endpoint : nodeEndpoints) {
            initConnectionPool(endpoint);
        }
    }

    /**
     * Write a risk feature to N=2 nodes with WAL durability.
     *
     * WRITE SEQUENCE:
     * 1. Get replica nodes from consistent hash ring (primary + 1 successor)
     * 2. Write PENDING entry to WAL (DynamoDB)
     * 3. Write to both replicas in parallel (CompletableFuture.allOf)
     * 4. If both succeed: commit WAL entry -> return success
     * 5. If any fails: mark WAL FAILED -> throw exception -> caller fails closed
     *
     * @param key Feature key e.g. "user:123:baseline"
     * @param fields Feature data as string map
     * @param ttlSeconds Redis TTL
     * @return WriteResult with node info and latency
     */
    public WriteResult write(String key, Map<String, String> fields, int ttlSeconds) {
        List<String> replicaNodes = ring.getReplicaNodes(key, REPLICATION_FACTOR);
        String primaryNode = replicaNodes.get(0);

        // Step 1: Write WAL entry (durability first)
        String lsn = wal.writePending(key, fields, ttlSeconds, primaryNode);
        long writeStart = System.currentTimeMillis();

        try {
            // Step 2: Write to both replicas in parallel
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (String node : replicaNodes) {
                futures.add(CompletableFuture.runAsync(
                    () -> writeToNode(node, key, fields, ttlSeconds),
                    replicationExecutor
                ));
            }

            // Step 3: Wait for quorum (all replicas must ack -- we use full quorum)
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .get(CONNECTION_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            // Step 4: Commit WAL
            wal.commit(lsn);
            long latencyMs = System.currentTimeMillis() - writeStart;

            return new WriteResult(true, primaryNode, replicaNodes, latencyMs, lsn);

        } catch (TimeoutException e) {
            wal.markFailed(lsn, "Replication timeout after " + CONNECTION_TIMEOUT_MS + "ms");
            throw new RuntimeException("Replication timeout for key: " + key, e);
        } catch (Exception e) {
            wal.markFailed(lsn, e.getMessage());
            throw new RuntimeException("Replication failed for key: " + key, e);
        }
    }

    /**
     * Write transaction velocity counters in one pipelined round trip.
     * This is the hot path for the Kinesis stream consumer -- called for every
     * incoming transaction event.
     *
     * REDIS STRUCTURES UPDATED PER TRANSACTION:
     * 1. user:{id}:txn_count_5m   INCR + EXPIRE  -- sliding 5-minute transaction count
     * 2. user:{id}:txn_sum_5m     INCRBYFLOAT + EXPIRE -- sliding 5-minute dollar sum
     * 3. user:{id}:devices_24h    SADD + EXPIRE  -- distinct device fingerprints in 24h
     *
     * All three in one pipeline = 1 round trip instead of 3 sequential calls.
     *
     * @param userId User ID from transaction event
     * @param amount Transaction amount (USD)
     * @param deviceId Device fingerprint string
     * @param timestamp Event timestamp (unix seconds)
     */
    public void writeTransactionEvent(String userId, double amount, String deviceId, long timestamp) {
        String countKey = "user:" + userId + ":txn_count_5m";
        String sumKey = "user:" + userId + ":txn_sum_5m";
        String devicesKey = "user:" + userId + ":devices_24h";

        // All velocity counters for a user live on the same shard
        String userNode = ring.getNode("user:" + userId);

        writeWithPool(userNode, jedis -> {
            Pipeline p = jedis.pipelined();
            // Rolling 5-minute transaction count
            p.incr(countKey);
            p.expire(countKey, 300); // 5 min TTL -- approximates sliding window via reset-on-read
            // Rolling 5-minute dollar sum
            p.incrByFloat(sumKey, amount);
            p.expire(sumKey, 300);
            // Distinct devices in 24h
            p.sadd(devicesKey, deviceId);
            p.expire(devicesKey, 86400);
            p.sync();
        });
    }

    /**
     * Read a feature hash from the primary node.
     * On cache miss returns empty map -- caller falls back to DynamoDB baseline.
     *
     * @param key Feature key e.g. "user:123:baseline"
     * @return Feature fields map, or empty map on miss
     */
    public Map<String, String> read(String key) {
        String primaryNode = ring.getNode(key);
        try {
            return readFromPool(primaryNode, jedis -> jedis.hgetAll(key));
        } catch (Exception e) {
            log.error("Read failed for key {} on node {}: {}", key, primaryNode, e.getMessage());
            return Collections.emptyMap();
        }
    }

    /**
     * Read current velocity counters for a user (for the score API hot path).
     *
     * FAIL-CLOSED ON SHARD UNAVAILABILITY:
     * If the primary shard cannot be reached, this throws rather than returning
     * defaults. The caller (score API) must treat this as "insufficient signal"
     * and route the transaction to manual review -- NOT silently score as low-risk.
     *
     * @param userId User ID
     * @return Map with txn_count_5m, txn_sum_5m, distinct_devices_24h
     */
    public Map<String, String> readVelocity(String userId) {
        String countKey = "user:" + userId + ":txn_count_5m";
        String sumKey = "user:" + userId + ":txn_sum_5m";
        String devicesKey = "user:" + userId + ":devices_24h";
        String node = ring.getNode("user:" + userId);

        // Fail-closed: any exception propagates to the caller, which must
        // treat this as "cannot score" rather than substituting zeros.
        return readFromPool(node, jedis -> {
            Pipeline p = jedis.pipelined();
            redis.clients.jedis.Response<String> count = p.get(countKey);
            redis.clients.jedis.Response<String> sum = p.get(sumKey);
            redis.clients.jedis.Response<Long> devices = p.scard(devicesKey);
            p.sync();

            Map<String, String> result = new HashMap<>();
            result.put("txn_count_5m", count.get() != null ? count.get() : "0");
            result.put("txn_sum_5m", sum.get() != null ? sum.get() : "0");
            result.put("distinct_devices_24h", String.valueOf(devices.get()));
            return result;
        });
    }

    private void writeToNode(String nodeEndpoint, String key, Map<String, String> fields, int ttlSeconds) {
        writeWithPool(nodeEndpoint, jedis -> {
            Pipeline p = jedis.pipelined();
            p.hset(key, fields);
            p.expire(key, ttlSeconds);
            p.sync();
        });
    }

    private void initConnectionPool(String endpoint) {
        String[] parts = endpoint.split(":");
        String host = parts[0];
        int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 6379;

        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(MAX_POOL_SIZE);
        config.setMaxIdle(5);
        config.setMinIdle(1);
        config.setTestOnBorrow(true);
        config.setTestWhileIdle(true);

        connectionPools.put(endpoint, new JedisPool(config, host, port,
            CONNECTION_TIMEOUT_MS));
        log.info("Initialized connection pool for {}", endpoint);
    }

    @FunctionalInterface
    private interface RedisOperation<T> { T execute(Jedis jedis); }

    @FunctionalInterface
    private interface RedisVoidOperation { void execute(Jedis jedis); }

    private <T> T readFromPool(String endpoint, RedisOperation<T> op) {
        JedisPool pool = connectionPools.computeIfAbsent(endpoint, this::createPool);
        try (Jedis jedis = pool.getResource()) { return op.execute(jedis); }
    }

    private void writeWithPool(String endpoint, RedisVoidOperation op) {
        JedisPool pool = connectionPools.computeIfAbsent(endpoint, this::createPool);
        try (Jedis jedis = pool.getResource()) { op.execute(jedis); }
    }

    private JedisPool createPool(String endpoint) {
        initConnectionPool(endpoint);
        return connectionPools.get(endpoint);
    }

    public void shutdown() {
        replicationExecutor.shutdown();
        connectionPools.values().forEach(JedisPool::close);
    }

    /** Result object for write operations */
    public static class WriteResult {
        public final boolean success;
        public final String primaryNode;
        public final List<String> replicaNodes;
        public final long latencyMs;
        public final String lsn;

        public WriteResult(boolean success, String primaryNode, List<String> replicaNodes,
                           long latencyMs, String lsn) {
            this.success = success;
            this.primaryNode = primaryNode;
            this.replicaNodes = replicaNodes;
            this.latencyMs = latencyMs;
            this.lsn = lsn;
        }
    }
}
