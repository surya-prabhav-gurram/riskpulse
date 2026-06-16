package com.riskpulse;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for ConsistentHashRing.
 * Tests correctness of hashing, load distribution, and ring operations.
 */
class ConsistentHashRingTest {

    private ConsistentHashRing ring;

    @BeforeEach
    void setUp() {
        ring = new ConsistentHashRing();
    }

    @Test
    @DisplayName("Empty ring throws on getNode")
    void testEmptyRingThrows() {
        assertThrows(IllegalStateException.class, () -> ring.getNode("user:123:velocity"));
    }

    @Test
    @DisplayName("Single node serves all keys")
    void testSingleNodeServesAllKeys() {
        ring.addNode("node1:6379");
        assertEquals("node1:6379", ring.getNode("user:1:velocity"));
        assertEquals("node1:6379", ring.getNode("user:99999:velocity"));
        assertEquals("node1:6379", ring.getNode("device:42:fingerprint"));
    }

    @Test
    @DisplayName("Same key always maps to same node (deterministic)")
    void testDeterministicHashing() {
        ring.addNode("node1:6379");
        ring.addNode("node2:6379");
        ring.addNode("node3:6379");

        String node1 = ring.getNode("user:123:velocity");
        String node2 = ring.getNode("user:123:velocity");
        String node3 = ring.getNode("user:123:velocity");
        assertEquals(node1, node2);
        assertEquals(node2, node3);
    }

    @Test
    @DisplayName("Load distribution is balanced with virtual nodes")
    void testLoadDistribution() {
        ring.addNode("node1:6379");
        ring.addNode("node2:6379");
        ring.addNode("node3:6379");

        // Simulate routing 10,000 keys
        Map<String, Integer> distribution = new HashMap<>();
        distribution.put("node1:6379", 0);
        distribution.put("node2:6379", 0);
        distribution.put("node3:6379", 0);

        int totalKeys = 10_000;
        for (int i = 0; i < totalKeys; i++) {
            String node = ring.getNode("user:" + i + ":velocity");
            distribution.merge(node, 1, Integer::sum);
        }

        // Each node should handle roughly 33% +/- 10% of keys
        for (Map.Entry<String, Integer> entry : distribution.entrySet()) {
            double percentage = (double) entry.getValue() / totalKeys * 100;
            assertTrue(percentage >= 23.0 && percentage <= 43.0,
                "Node " + entry.getKey() + " handles " + percentage + "% -- imbalanced");
        }
    }

    @Test
    @DisplayName("Adding a node migrates only 1/N keys approximately")
    void testNodeAdditionMigratesMinimalKeys() {
        ring.addNode("node1:6379");
        ring.addNode("node2:6379");

        // Record which node serves each key with 2 nodes
        Map<String, String> before = new HashMap<>();
        int totalKeys = 1000;
        for (int i = 0; i < totalKeys; i++) {
            before.put("user:" + i + ":velocity", ring.getNode("user:" + i + ":velocity"));
        }

        // Add a third node
        ring.addNode("node3:6379");

        // Count how many keys changed nodes
        int changed = 0;
        for (int i = 0; i < totalKeys; i++) {
            String key = "user:" + i + ":velocity";
            if (!before.get(key).equals(ring.getNode(key))) changed++;
        }

        double pctChanged = (double) changed / totalKeys * 100;
        // With 3 nodes, approximately 1/3 of keys should move -- allow 15-50% range
        assertTrue(pctChanged >= 15 && pctChanged <= 50,
            "Expected ~33% key migration on adding 3rd node, got " + pctChanged + "%");
        System.out.println("Keys migrated when adding node3: " + pctChanged + "%");
    }

    @Test
    @DisplayName("Removing a node routes its keys to successor")
    void testNodeRemovalRoutesToSuccessor() {
        ring.addNode("node1:6379");
        ring.addNode("node2:6379");
        ring.addNode("node3:6379");

        // Find a key owned by node2
        String testKey = null;
        for (int i = 0; i < 10000; i++) {
            if ("node2:6379".equals(ring.getNode("user:" + i + ":velocity"))) {
                testKey = "user:" + i + ":velocity";
                break;
            }
        }
        assertNotNull(testKey, "Could not find a key owned by node2");

        // Remove node2
        ring.removeNode("node2:6379");

        // Key should now route to a remaining node
        String newNode = ring.getNode(testKey);
        assertNotEquals("node2:6379", newNode);
        assertTrue(newNode.equals("node1:6379") || newNode.equals("node3:6379"));
    }

    @Test
    @DisplayName("getReplicaNodes returns N distinct physical nodes")
    void testReplicaNodesAreDistinct() {
        ring.addNode("node1:6379");
        ring.addNode("node2:6379");
        ring.addNode("node3:6379");

        List<String> replicas = ring.getReplicaNodes("user:123:velocity", 2);
        assertEquals(2, replicas.size());
        assertNotEquals(replicas.get(0), replicas.get(1));
    }

    @Test
    @DisplayName("Ring size is VIRTUAL_NODES * physical nodes")
    void testRingSize() {
        ring.addNode("node1:6379");
        assertEquals(150, ring.size()); // VIRTUAL_NODES = 150
        ring.addNode("node2:6379");
        assertEquals(300, ring.size());
        ring.removeNode("node1:6379");
        assertEquals(150, ring.size());
    }

    @Test
    @DisplayName("Hash function produces deterministic values")
    void testHashDeterminism() {
        long h1 = ring.hash("user:123:velocity");
        long h2 = ring.hash("user:123:velocity");
        assertEquals(h1, h2);
        assertNotEquals(ring.hash("user:123:velocity"), ring.hash("user:124:velocity"));
    }

    @Test
    @DisplayName("Physical nodes list is updated on add/remove")
    void testPhysicalNodesList() {
        ring.addNode("node1:6379");
        ring.addNode("node2:6379");
        assertEquals(2, ring.getPhysicalNodes().size());
        ring.removeNode("node1:6379");
        assertEquals(1, ring.getPhysicalNodes().size());
        assertEquals("node2:6379", ring.getPhysicalNodes().get(0));
    }
}
