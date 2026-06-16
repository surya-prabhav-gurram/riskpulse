package com.riskpulse;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * ShardRouterFactory -- Main public interface for the consistent-hashing shard router.
 *
 * This class is the entry point packaged into the Lambda Layer
 * (shard-router-layer.jar) and used by the streaming consumer / score API
 * Lambdas, as well as via the CLI for diagnostics.
 *
 * DESIGN PRINCIPLES:
 * - All durable writes go through the WAL before touching Redis
 * - All reads go to the primary node (no read-from-replica to avoid stale reads)
 * - Velocity counter writes are optimized for throughput (single pipeline round trip)
 * - Reads fail CLOSED: a shard-unavailable exception propagates to the caller,
 *   which must treat it as "insufficient signal" (route to manual review),
 *   never as "assume zero risk"
 * - The factory initializes from environment variables -- no config files needed in Lambda
 */
public class ShardRouterFactory {

    private static final Logger log = LoggerFactory.getLogger(ShardRouterFactory.class);

    private final ConsistentHashRing ring;
    private final WriteAheadLog wal;
    private final ReplicationManager replicationManager;

    /**
     * Initialize from environment variables.
     * Expected env vars:
     *   REDIS_NODES       -- comma-separated ElastiCache endpoints e.g. "host1:6379,host2:6379"
     *   WAL_TABLE_NAME    -- DynamoDB WAL table name
     *   AWS_REGION        -- AWS region e.g. "us-east-1"
     */
    public ShardRouterFactory() {
        String redisNodes = System.getenv().getOrDefault("REDIS_NODES", "localhost:6379");
        String walTableName = System.getenv().getOrDefault("WAL_TABLE_NAME", "riskpulse-wal");
        String awsRegion = System.getenv().getOrDefault("AWS_REGION", "us-east-1");

        List<String> nodeEndpoints = Arrays.asList(redisNodes.split(","));
        log.info("Initializing ShardRouter with {} nodes, WAL table: {}", nodeEndpoints.size(), walTableName);

        this.ring = new ConsistentHashRing();
        nodeEndpoints.forEach(ring::addNode);

        DynamoDbClient dynamoDb = DynamoDbClient.builder()
            .region(Region.of(awsRegion))
            .build();

        this.wal = new WriteAheadLog(dynamoDb, walTableName);
        this.replicationManager = new ReplicationManager(ring, wal, nodeEndpoints);

        log.info("ShardRouter initialized. Ring distribution: {}", ring.getLoadDistribution());
    }

    /**
     * Write a feature hash to ElastiCache via the shard router.
     * Performs WAL write -> parallel replica writes -> WAL commit.
     *
     * @param key Feature key e.g. "user:123:baseline"
     * @param fields Feature data map
     * @param ttlSeconds Redis TTL in seconds
     * @return WriteResult with latency and replica info
     */
    public ReplicationManager.WriteResult write(String key, Map<String, String> fields, int ttlSeconds) {
        return replicationManager.write(key, fields, ttlSeconds);
    }

    /**
     * Write a transaction event's velocity counters in one pipelined round trip.
     * Optimized for the Kinesis consumer hot path.
     *
     * @param userId    User ID
     * @param amount    Transaction amount (USD)
     * @param deviceId  Device fingerprint
     * @param timestamp Unix timestamp seconds
     */
    public void writeTransactionEvent(String userId, double amount, String deviceId, long timestamp) {
        replicationManager.writeTransactionEvent(userId, amount, deviceId, timestamp);
    }

    /**
     * Read a feature from the primary ElastiCache shard.
     * Returns empty map on cache miss -- caller should fall back to DynamoDB.
     *
     * @param key Feature key
     * @return Feature fields map or empty map on miss
     */
    public Map<String, String> read(String key) {
        return replicationManager.read(key);
    }

    /**
     * Read current velocity counters for a user (score API hot path).
     * FAILS CLOSED: throws on shard unavailability rather than returning defaults.
     *
     * @param userId User ID
     * @return Map with txn_count_5m, txn_sum_5m, distinct_devices_24h
     */
    public Map<String, String> readVelocity(String userId) {
        return replicationManager.readVelocity(userId);
    }

    /**
     * Get the responsible node for a key (for diagnostics and dashboard).
     */
    public String getNode(String key) {
        return ring.getNode(key);
    }

    /**
     * Get replica nodes for a key (for diagnostics).
     */
    public List<String> getReplicaNodes(String key) {
        return ring.getReplicaNodes(key, 2);
    }

    /**
     * Get WAL metrics for the monitoring dashboard.
     */
    public Map<String, Long> getWalMetrics() {
        return wal.getMetrics();
    }

    /**
     * Get ring load distribution for the shard visualization.
     */
    public Map<String, Double> getRingDistribution() {
        return ring.getLoadDistribution();
    }

    /**
     * Get all physical nodes in the ring.
     */
    public List<String> getPhysicalNodes() {
        return ring.getPhysicalNodes();
    }

    public void shutdown() {
        wal.shutdown();
        replicationManager.shutdown();
    }

    /**
     * CLI entry point for diagnostics.
     * Output for ring-distribution, get-replicas, and wal-metrics is JSON
     * so it can be parsed directly by other tools.
     *
     * Usage:
     *   get-node <key>
     *   get-replicas <key>
     *   ring-distribution
     *   wal-metrics
     */
    public static void main(String[] args) {
        ShardRouterFactory router = new ShardRouterFactory();
        try {
            if (args.length == 0) {
                System.out.println("Ring distribution: " + router.getRingDistribution());
                System.out.println("Node for 'user:123:velocity': " + router.getNode("user:123:velocity"));
                System.out.println("Replicas for 'user:123:velocity': " + router.getReplicaNodes("user:123:velocity"));
                return;
            }
            String cmd = args[0];
            switch (cmd) {
                case "get-node":
                    System.out.println(router.getNode(args[1]));
                    break;
                case "get-replicas":
                    System.out.println(toJsonArray(router.getReplicaNodes(args[1])));
                    break;
                case "ring-distribution":
                    System.out.println(toJsonObject(router.getRingDistribution()));
                    break;
                case "wal-metrics":
                    System.out.println(toJsonObject(router.getWalMetrics()));
                    break;
                default:
                    System.err.println("Unknown command: " + cmd);
                    System.exit(1);
            }
        } finally {
            router.shutdown();
        }
    }

    private static String toJsonArray(List<String> values) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) sb.append(",");
            sb.append("\"").append(values.get(i)).append("\"");
        }
        return sb.append("]").toString();
    }

    private static String toJsonObject(Map<String, ?> map) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, ?> e : map.entrySet()) {
            if (!first) sb.append(",");
            sb.append("\"").append(e.getKey()).append("\":").append(e.getValue());
            first = false;
        }
        return sb.append("}").toString();
    }
}
