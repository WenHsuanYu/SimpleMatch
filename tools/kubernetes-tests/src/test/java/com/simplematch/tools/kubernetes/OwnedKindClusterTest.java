package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class OwnedKindClusterTest {
  private static final String CLUSTER = "simplematch-s3-12345678-123";
  private static final String ID = "a".repeat(64);
  private static final String ANCHOR = "simplematch-provenance-12345678";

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
  void bindsCleanupAuthorityToTheFourOriginalDockerCreateEvents() {
    final var nodes =
        List.of(
            namedNode("0".repeat(64), CLUSTER, CLUSTER + "-control-plane", "control-plane"),
            namedNode("1".repeat(64), CLUSTER, CLUSTER + "-worker", "worker"),
            namedNode("2".repeat(64), CLUSTER, CLUSTER + "-worker2", "worker"),
            namedNode("3".repeat(64), CLUSTER, CLUSTER + "-worker3", "worker"));
    final var from = Instant.parse("2026-12-04T01:00:00Z");
    final var until = from.plusSeconds(60);
    final var created = nodes.stream().map(node -> creation(node, from.plusSeconds(1))).toList();
    final var anchored = new ArrayList<JsonNode>();
    anchored.add(anchor(from.plusNanos(100)));
    anchored.addAll(created);
    assertDoesNotThrow(() ->
        OwnedKindCluster.requireCreationEvents(anchored, nodes, CLUSTER, from, until, ANCHOR));
    assertThrows(
        IllegalStateException.class,
        () -> OwnedKindCluster.requireCreationEvents(created, nodes, CLUSTER, from, until, ANCHOR),
        "four visible creates without the preceding event anchor do not prove history"
            + " completeness");

    final var substituted =
        List.of(
            nodes.get(0),
            nodes.get(1),
            nodes.get(2),
            namedNode("4".repeat(64), CLUSTER, CLUSTER + "-worker3", "worker"));
    assertThrows(
        IllegalStateException.class,
        () ->
            OwnedKindCluster.requireCreationEvents(
                anchored, substituted, CLUSTER, from, until, ANCHOR));
    assertThrows(
        IllegalStateException.class,
        () -> OwnedKindCluster.requireSameNodes(nodes, substituted, CLUSTER),
        "a second Docker inspect cannot replace provenance-verified cleanup IDs");
    final var recreated = new ArrayList<>(anchored);
    recreated.add(creation(substituted.get(3), from.plusSeconds(2)));
    assertThrows(
        IllegalStateException.class,
        () ->
            OwnedKindCluster.requireCreationEvents(
                recreated, substituted, CLUSTER, from, until, ANCHOR));
    final var missing = new ArrayList<>(anchored);
    missing.removeLast();
    assertThrows(
        IllegalStateException.class,
        () -> OwnedKindCluster.requireCreationEvents(missing, nodes, CLUSTER, from, until, ANCHOR));
    assertThrows(
        IllegalStateException.class,
        () ->
            OwnedKindCluster.requireCreationEvents(
                anchored, nodes, CLUSTER, from.plusSeconds(5), until, ANCHOR));
    assertThrows(
        IllegalStateException.class,
        () ->
            OwnedKindCluster.requireCreationEvents(
                Collections.nCopies(256, anchored.getFirst()),
                nodes,
                CLUSTER,
                from,
                until,
                ANCHOR));
    final var destroyed = new ArrayList<>(anchored);
    final var event = (ObjectNode) creation(nodes.getFirst(), from.plusSeconds(2));
    event.put("Action", "destroy");
    destroyed.add(event);
    assertThrows(
        IllegalStateException.class,
        () ->
            OwnedKindCluster.requireCreationEvents(destroyed, nodes, CLUSTER, from, until, ANCHOR));
  }

  private static JsonNode anchor(Instant time) {
    return new ObjectMapper()
        .valueToTree(
            Map.of(
                "Type",
                "volume",
                "Action",
                "create",
                "timeNano",
                time.getEpochSecond() * 1_000_000_000L + time.getNano(),
                "Actor",
                Map.of("ID", ANCHOR, "Attributes", Map.of("driver", "local"))));
  }

  private static JsonNode creation(JsonNode node, Instant time) {
    return new ObjectMapper()
        .valueToTree(
            Map.of(
                "Type",
                "container",
                "Action",
                "create",
                "timeNano",
                time.getEpochSecond() * 1_000_000_000L,
                "Actor",
                Map.of(
                    "ID",
                    node.path("Id").asText(),
                    "Attributes",
                    Map.of(
                        "name", node.path("Name").asText().substring(1),
                        "io.x-k8s.kind.cluster", CLUSTER,
                        "io.x-k8s.kind.role",
                            node.at("/Config/Labels/io.x-k8s.kind.role").asText()))));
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
