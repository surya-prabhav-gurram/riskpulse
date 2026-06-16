package com.riskpulse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.io.InputStream;
import java.util.Iterator;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Cross-language parity test.
 *
 * Loads ring_parity_fixture.json -- generated from the Python
 * ConsistentHashRing (consistent_hash_ring.py) -- and asserts that THIS Java
 * ConsistentHashRing produces the identical (key -> node) assignments and the
 * identical raw hash values. test_consistent_hash_ring.py asserts the same
 * fixture from the Python side.
 *
 * Together these guarantee the streaming/score Lambdas (Python) and the
 * shard-router layer (Java) route every key to the SAME ElastiCache shard. If
 * either implementation drifts -- a different hash, vnode key format, or
 * lookup rule -- one side fails this test. This is the executable proof behind
 * the "consistent routing parity" claim in the code comments and README.
 */
class RingParityTest {

    @Test
    @DisplayName("Java ring matches the Python-generated parity fixture exactly")
    void testJavaMatchesPythonFixture() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        JsonNode fx;
        try (InputStream in = getClass().getResourceAsStream("/ring_parity_fixture.json")) {
            assertNotNull(in, "ring_parity_fixture.json not found on test classpath");
            fx = mapper.readTree(in);
        }

        ConsistentHashRing ring = new ConsistentHashRing();
        for (JsonNode node : fx.get("nodes")) {
            ring.addNode(node.asText());
        }

        // 1. Hash function parity: raw signed-long hashes must match.
        Iterator<Map.Entry<String, JsonNode>> hs = fx.get("hash_samples").fields();
        while (hs.hasNext()) {
            Map.Entry<String, JsonNode> e = hs.next();
            assertEquals(e.getValue().asLong(), ring.hash(e.getKey()),
                "hash drift for key: " + e.getKey());
        }

        // 2. Assignment parity: every key must route to the same node.
        Iterator<Map.Entry<String, JsonNode>> it = fx.get("assignments").fields();
        int checked = 0;
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            assertEquals(e.getValue().asText(), ring.getNode(e.getKey()),
                "assignment drift for key: " + e.getKey());
            checked++;
        }
        assertTrue(checked > 0, "fixture had no assignments");
    }
}
