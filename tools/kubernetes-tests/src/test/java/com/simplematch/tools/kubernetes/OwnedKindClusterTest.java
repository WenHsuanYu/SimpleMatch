package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class OwnedKindClusterTest {
  private static final String CLUSTER = "simplematch-s3-12345678-123";
  private static final String ID = "a".repeat(64);

  @Test
  void permitsOnlyTheExactObservedDockerNode() {
    assertTrue(OwnedKindCluster.matchesOriginalNode(node(ID, CLUSTER), CLUSTER, Set.of(ID)));
  }

  @Test
  void rejectsReplacedContainerForeignClusterAndUnknownNode() {
    assertFalse(
        OwnedKindCluster.matchesOriginalNode(node("b".repeat(64), CLUSTER), CLUSTER, Set.of(ID)));
    assertFalse(
        OwnedKindCluster.matchesOriginalNode(node(ID, "simplematch-live"), CLUSTER, Set.of(ID)));
    assertFalse(
        OwnedKindCluster.matchesOriginalNode(node(ID, CLUSTER), CLUSTER, Set.of("b".repeat(64))));
  }

  @Test
  void refusesToCaptureForeignContainersThatOnlyShareTheClusterLabel() {
    final var original =
        List.of(
            namedNode("0".repeat(64), CLUSTER, CLUSTER + "-control-plane", "control-plane"),
            namedNode("1".repeat(64), CLUSTER, CLUSTER + "-worker", "worker"),
            namedNode("2".repeat(64), CLUSTER, CLUSTER + "-worker2", "worker"),
            namedNode("3".repeat(64), CLUSTER, CLUSTER + "-worker3", "worker"));
    assertDoesNotThrow(() -> OwnedKindCluster.requireCanonicalNodes(original, CLUSTER));
    final var forged =
        List.of(
            original.get(0),
            original.get(1),
            original.get(2),
            namedNode("4".repeat(64), CLUSTER, "foreign-worker", "worker"));
    assertThrows(
        IllegalStateException.class, () -> OwnedKindCluster.requireCanonicalNodes(forged, CLUSTER));
  }

  @Test
  void rejectsSubstitutionAfterInitialNodeCapture() {
    final var nodes =
        List.of(
            namedNode("0".repeat(64), CLUSTER, CLUSTER + "-control-plane", "control-plane"),
            namedNode("1".repeat(64), CLUSTER, CLUSTER + "-worker", "worker"),
            namedNode("2".repeat(64), CLUSTER, CLUSTER + "-worker2", "worker"),
            namedNode("3".repeat(64), CLUSTER, CLUSTER + "-worker3", "worker"));
    assertDoesNotThrow(() -> OwnedKindCluster.requireSameNodes(nodes, nodes, CLUSTER));
    final var substituted =
        List.of(
            nodes.get(0),
            nodes.get(1),
            nodes.get(2),
            namedNode("4".repeat(64), CLUSTER, CLUSTER + "-worker3", "worker"));
    assertThrows(
        IllegalStateException.class,
        () -> OwnedKindCluster.requireSameNodes(nodes, substituted, CLUSTER));
  }

  private static JsonNode namedNode(String id, String cluster, String name, String role) {
    return new ObjectMapper()
        .valueToTree(
            Map.of(
                "Id",
                id,
                "Name",
                "/" + name,
                "Config",
                Map.of(
                    "Labels",
                    Map.of("io.x-k8s.kind.cluster", cluster, "io.x-k8s.kind.role", role))));
  }

  private static JsonNode node(String id, String cluster) {
    return new ObjectMapper()
        .valueToTree(
            Map.of("Id", id, "Config", Map.of("Labels", Map.of("io.x-k8s.kind.cluster", cluster))));
  }
}
