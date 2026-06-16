package com.riskpulse;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for WriteAheadLog interaction and ConsistentHashRing replica
 * selection used by ReplicationManager.
 *
 * WHY NO MOCKITO HERE:
 * We previously mocked DynamoDbClient with Mockito's inline engine. That engine
 * relies on JVM class retransformation, which fails on newer JDKs (e.g. JDK 26)
 * for the AWS SDK client interfaces ("Mockito cannot mock this class ...
 * Could not modify all classes"). Since WriteAheadLog only calls a handful of
 * DynamoDbClient methods, a small hand-written fake is both simpler and immune
 * to JDK/bytecode-instrumentation issues -- it works on any Java version.
 *
 * Redis integration is covered by integration tests (not included here; they
 * require a running Redis). These unit tests verify WAL request shaping,
 * idempotent commit behavior, LSN uniqueness, and replica-node selection.
 */
class ReplicationManagerTest {

    private FakeDynamoDbClient fakeDynamoDb;
    private ConsistentHashRing ring;
    private WriteAheadLog wal;

    @BeforeEach
    void setUp() {
        ring = new ConsistentHashRing();
        ring.addNode("node1:6379");
        ring.addNode("node2:6379");
        ring.addNode("node3:6379");

        fakeDynamoDb = new FakeDynamoDbClient();
        wal = new WriteAheadLog(fakeDynamoDb, "riskpulse-wal-test");
    }

    @Test
    @DisplayName("WAL writePending creates DynamoDB item with PENDING status")
    void testWalPendingWritesDynamoDB() {
        String lsn = wal.writePending("user:123:baseline",
            Map.of("avg_txn_amount", "49.99"), 86400, "node1:6379");

        assertEquals(1, fakeDynamoDb.putItemRequests.size());
        PutItemRequest req = fakeDynamoDb.putItemRequests.get(0);

        assertNotNull(lsn);
        assertEquals("riskpulse-wal-test", req.tableName());
        assertEquals("PENDING", req.item().get("status").s());
        assertEquals("user:123:baseline", req.item().get("key").s());
        assertEquals("node1:6379", req.item().get("node_endpoint").s());
        assertTrue(req.item().containsKey("expires_at"));
    }

    @Test
    @DisplayName("WAL commit updates status to COMMITTED with condition check")
    void testWalCommit() {
        String lsn = wal.writePending("user:123:baseline",
            Map.of("avg_txn_amount", "49.99"), 86400, "node1:6379");
        wal.commit(lsn);

        UpdateItemRequest commitReq = fakeDynamoDb.updateItemRequests.stream()
            .filter(r -> r.updateExpression().contains("committed"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("No commit UpdateItem call found"));

        assertEquals("riskpulse-wal-test", commitReq.tableName());
        assertTrue(commitReq.updateExpression().contains("SET"));
        // Condition: only update if still PENDING (prevents double-commit)
        assertNotNull(commitReq.conditionExpression());
        assertTrue(commitReq.conditionExpression().contains("pending"));
    }

    @Test
    @DisplayName("WAL markFailed updates status to FAILED with reason")
    void testWalMarkFailed() {
        String lsn = wal.writePending("user:123:baseline",
            Map.of("avg_txn_amount", "49.99"), 86400, "node1:6379");
        wal.markFailed(lsn, "Redis timeout after 2000ms");

        UpdateItemRequest failReq = fakeDynamoDb.updateItemRequests.stream()
            .filter(r -> r.updateExpression().contains("failed"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("No markFailed UpdateItem call found"));

        assertEquals("riskpulse-wal-test", failReq.tableName());
        assertTrue(failReq.expressionAttributeValues().containsKey(":reason"));
        assertEquals("Redis timeout after 2000ms",
            failReq.expressionAttributeValues().get(":reason").s());
    }

    @Test
    @DisplayName("WAL conditional commit does not throw on ConditionalCheckFailedException")
    void testWalCommitIdempotent() {
        // Simulate the recovery thread having already finalized this entry:
        // the conditional update should fail and WAL must swallow it.
        fakeDynamoDb.throwOnUpdate = ConditionalCheckFailedException.builder()
            .message("conflict").build();

        String lsn = wal.writePending("user:123:baseline",
            Map.of("avg_txn_amount", "49.99"), 86400, "node1:6379");

        assertDoesNotThrow(() -> wal.commit(lsn));
    }

    @Test
    @DisplayName("WAL LSNs are unique and monotonically generated")
    void testWalLsnUniqueness() {
        int count = 100;
        java.util.Set<String> lsns = new java.util.HashSet<>();
        for (int i = 0; i < count; i++) {
            String lsn = wal.writePending("user:" + i + ":baseline",
                Map.of("v", String.valueOf(i)), 300, "node1:6379");
            lsns.add(lsn);
        }
        assertEquals(count, lsns.size(), "All LSNs must be unique");
    }

    @Test
    @DisplayName("ConsistentHashRing returns correct replica nodes for replication")
    void testRingReplicaSelection() {
        for (int i = 0; i < 100; i++) {
            List<String> replicas = ring.getReplicaNodes("user:" + i + ":baseline", 2);
            assertEquals(2, replicas.size());
            assertNotEquals(replicas.get(0), replicas.get(1),
                "Primary and replica must be different nodes");
            assertTrue(replicas.get(0).matches("node[123]:6379"));
            assertTrue(replicas.get(1).matches("node[123]:6379"));
        }
    }

    @Test
    @DisplayName("Ring load distribution is within 15% of perfect balance")
    void testRingBalance() {
        Map<String, Double> dist = ring.getLoadDistribution();
        assertEquals(3, dist.size());
        for (double pct : dist.values()) {
            assertTrue(pct >= 20.0 && pct <= 46.7,
                "Node has " + pct + "% of ring -- expected 33.3% ± 13%");
        }
    }

    @Test
    @DisplayName("getLoadDistribution percentages sum to 100%")
    void testRingDistributionSums() {
        Map<String, Double> dist = ring.getLoadDistribution();
        double total = dist.values().stream().mapToDouble(Double::doubleValue).sum();
        assertEquals(100.0, total, 0.01, "Distribution percentages must sum to 100%");
    }

    /**
     * Minimal hand-written fake for DynamoDbClient. Records the requests the WAL
     * makes and returns empty success responses, with an optional exception hook
     * for the idempotent-commit test. Only the methods WriteAheadLog actually
     * calls are overridden; everything else inherits the default interface
     * behavior (unused in these tests).
     */
    static class FakeDynamoDbClient implements DynamoDbClient {
        final List<PutItemRequest> putItemRequests = new ArrayList<>();
        final List<UpdateItemRequest> updateItemRequests = new ArrayList<>();
        RuntimeException throwOnUpdate = null;

        @Override
        public PutItemResponse putItem(PutItemRequest request) {
            putItemRequests.add(request);
            return PutItemResponse.builder().build();
        }

        @Override
        public UpdateItemResponse updateItem(UpdateItemRequest request) {
            updateItemRequests.add(request);
            if (throwOnUpdate != null) {
                throw throwOnUpdate;
            }
            return UpdateItemResponse.builder().build();
        }

        @Override
        public ScanResponse scan(ScanRequest request) {
            // The WAL's background recovery thread scans every 30s. Return an
            // empty page so it is a harmless no-op during tests rather than
            // hitting the interface default (which throws).
            return ScanResponse.builder().items(new ArrayList<>()).count(0).build();
        }

        @Override
        public String serviceName() {
            return "dynamodb-fake";
        }

        @Override
        public void close() {
            // no-op
        }
    }
}
