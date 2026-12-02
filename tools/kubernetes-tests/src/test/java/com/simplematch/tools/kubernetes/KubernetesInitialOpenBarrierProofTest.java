package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Independently rejects missing or conflicting physical offset-zero source evidence. */
class KubernetesInitialOpenBarrierProofTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final KubernetesInitialOpenBarrierProof.ApprovedSource APPROVED =
      new KubernetesInitialOpenBarrierProof.ApprovedSource(
          "2026-08-17", "a".repeat(64), "routing-v1");

  @Test
  void requiresFiveOrderedPhysicalOpenBarriersFromTheApprovedArtifact() {
    assertDoesNotThrow(() -> KubernetesInitialOpenBarrierProof.requirePhysicalInitialBoundary(
        barriers(), APPROVED));
  }

  @Test
  void rejectsMissingExtraOrReorderedPhysicalPartitionsAndIncorrectTopic() {
    final var missing = barriers();
    ((ArrayNode) missing.path("records")).remove(4);
    reject(missing);
    final var extra = barriers();
    ((ArrayNode) extra.path("records")).add(barrier(4));
    reject(extra);
    final var reordered = barriers();
    ((ObjectNode) reordered.path("records").get(0)).put("partition", 3);
    reject(reordered);
    final var topic = barriers();
    topic.put("topic", "matching.events");
    reject(topic);
  }

  @Test
  void rejectsSixInitialRecordsWithAnExactCountRequirement() {
    final var extra = barriers();
    ((ArrayNode) extra.path("records")).add(barrier(4));

    final var problem = assertThrows(IllegalStateException.class,
        () -> KubernetesInitialOpenBarrierProof.requirePhysicalInitialBoundary(
            extra, APPROVED));
    assertEquals(
        "Local physical Open Barrier audit: Initial physical command evidence must contain "
            + "exactly five records", problem.getMessage());
  }

  @Test
  void rejectsChangedRawKeyCommandOrProvenanceEvenWithAConsistentOtherPartition() {
    for (String field : java.util.List.of("recordKey", "commandId", "tradingDay",
        "tradingSessionId", "artifactContentSha256", "routingAlgorithmVersion",
        "matchingImageDigest", "payloadSha256")) {
      final var corrupted = barriers();
      ((ObjectNode) corrupted.path("records").get(2)).put(field, "incorrect");
      reject(corrupted);
    }
    final var differentlyPinnedImage = barriers();
    ((ObjectNode) differentlyPinnedImage.path("records").get(1))
        .put("matchingImageDigest", "sha256:" + "d".repeat(64));
    reject(differentlyPinnedImage);
  }

  @Test
  void rejectsNonzeroInitialPositionAndInvalidCommandOrEventSchema() {
    for (String field : java.util.List.of("offset", "schemaVersion",
        "expectedPartitionCount", "eventSchemaVersion", "eventIdentityVersion")) {
      final var corrupted = barriers();
      ((ObjectNode) corrupted.path("records").get(0)).put(field, 2);
      reject(corrupted);
    }
    final var missing = barriers();
    ((ObjectNode) missing.path("records").get(3)).remove("eventSchemaVersion");
    reject(missing);
  }

  @Test
  void rejectsSelfConsistentKafkaArtifactThatDiffersFromApprovedInput() {
    final var altered = barriers();
    for (var record : altered.path("records")) {
      ((ObjectNode) record).put("artifactContentSha256", "b".repeat(64));
    }
    reject(altered);
  }

  @Test
  void rejectsDuplicateCanonicalCommandIdsAcrossPhysicalPartitions() {
    final var duplicated = barriers();
    final String firstId = duplicated.path("records").get(0).path("commandId").asText();
    final var second = (ObjectNode) duplicated.path("records").get(1);
    second.put("commandId", firstId);
    second.put("recordKey", firstId);
    reject(duplicated);
  }

  private static void reject(ObjectNode evidence) {
    assertThrows(IllegalStateException.class, () ->
        KubernetesInitialOpenBarrierProof.requirePhysicalInitialBoundary(evidence, APPROVED));
  }

  private static ObjectNode barriers() {
    final ArrayNode records = JSON.createArrayNode();
    for (int partition = 0; partition < 5; partition++) {
      records.add(barrier(partition));
    }
    final var value = JSON.createObjectNode();
    value.put("topic", "matching.commands").set("records", records);
    return value;
  }

  private static ObjectNode barrier(int partition) {
    final String id = UUID.nameUUIDFromBytes(
        ("open-barrier-" + partition).getBytes(StandardCharsets.UTF_8)).toString();
    return JSON.createObjectNode()
        .put("partition", partition).put("offset", 0)
        .put("recordKey", id).put("commandId", id)
        .put("schemaVersion", 1).put("expectedPartitionCount", 5)
        .put("eventSchemaVersion", 1).put("eventIdentityVersion", 1)
        .put("tradingDay", APPROVED.tradingDay())
        .put("tradingSessionId", APPROVED.tradingDay() + "-regular")
        .put("artifactContentSha256", APPROVED.artifactContentSha256())
        .put("routingAlgorithmVersion", APPROVED.routingAlgorithmVersion())
        .put("matchingImageDigest", "sha256:" + "b".repeat(64))
        .put("payloadSha256", "c".repeat(64));
  }
}
