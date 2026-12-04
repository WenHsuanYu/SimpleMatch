package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashSet;
import java.util.Objects;
import java.util.UUID;

/** Independently checks the physical initial command boundary used by the source audit. */
final class KubernetesInitialOpenBarrierProof {
  private static final int PARTITIONS = 5;
  private static final String TOPIC = "matching.commands";

  private KubernetesInitialOpenBarrierProof() {}

  /**
   * Pins the approved artifact and routing rather than accepting self-consistent Kafka evidence.
   */
  record ApprovedSource(
      String tradingDay, String artifactContentSha256, String routingAlgorithmVersion) {
    ApprovedSource {
      Objects.requireNonNull(tradingDay);
      Objects.requireNonNull(artifactContentSha256);
      Objects.requireNonNull(routingAlgorithmVersion);
    }
  }

  /** Requires all five offset-zero Open Barriers and the approved deployed session identity. */
  static void requirePhysicalInitialBoundary(JsonNode evidence, ApprovedSource approved) {
    Objects.requireNonNull(approved, "approved source identity is required");
    if (evidence == null || !TOPIC.equals(text(evidence, "topic"))) {
      throw invalid("initial boundary does not describe matching.commands");
    }
    final JsonNode records = evidence.path("records");
    if (!records.isArray() || records.size() != PARTITIONS) {
      throw invalid("Initial physical command evidence must contain exactly five records");
    }
    String matchingImage = null;
    final var commandIds = new HashSet<String>();
    for (int partition = 0; partition < PARTITIONS; partition++) {
      final JsonNode record = records.get(partition);
      requirePhysicalRecord(record, partition, approved);
      if (!commandIds.add(text(record, "commandId"))) {
        throw invalid("duplicate initial Open Barrier command ID across partitions");
      }
      final String observedImage = text(record, "matchingImageDigest");
      if (matchingImage == null) {
        matchingImage = observedImage;
      } else if (!matchingImage.equals(observedImage)) {
        throw invalid("Matching image identities differ between initial partitions");
      }
    }
  }

  private static void requirePhysicalRecord(JsonNode record, int partition,
      ApprovedSource approved) {
    requireInitialPositionAndVersions(record, partition);
    final String commandId = requireCanonicalCommandId(record);
    requireApprovedIdentity(record, approved, commandId);
    requireRawDigests(record);
  }

  private static void requireInitialPositionAndVersions(JsonNode record, int partition) {
    if (number(record, "partition") != partition || number(record, "offset") != 0
        || number(record, "schemaVersion") != 1
        || number(record, "expectedPartitionCount") != PARTITIONS
        || number(record, "eventSchemaVersion") != 1
        || number(record, "eventIdentityVersion") != 1) {
      throw invalid("initial Open Barrier physical partition, offset, or schema differs");
    }
  }

  private static String requireCanonicalCommandId(JsonNode record) {
    final String commandId = text(record, "commandId");
    try {
      if (!UUID.fromString(commandId).toString().equals(commandId)) {
        throw invalid("initial Open Barrier command ID is not canonical UUID text");
      }
    } catch (IllegalArgumentException invalid) {
      throw new IllegalStateException("initial Open Barrier command ID is invalid", invalid);
    }
    return commandId;
  }

  private static void requireApprovedIdentity(JsonNode record, ApprovedSource approved,
      String commandId) {
    if (!commandId.equals(text(record, "recordKey"))
        || !approved.tradingDay().equals(text(record, "tradingDay"))
        || !(approved.tradingDay() + "-regular").equals(text(record, "tradingSessionId"))
        || !approved.artifactContentSha256().equals(text(record, "artifactContentSha256"))
        || !approved.routingAlgorithmVersion().equals(text(record, "routingAlgorithmVersion"))) {
      throw invalid("initial physical Kafka command differs from approved source identity");
    }
  }

  private static void requireRawDigests(JsonNode record) {
    if (!text(record, "payloadSha256").matches("[0-9a-f]{64}")
        || !text(record, "matchingImageDigest").matches("sha256:[0-9a-f]{64}")) {
      throw invalid("physical initial command has an invalid payload or image digest");
    }
  }

  private static long number(JsonNode record, String field) {
    final JsonNode value = record == null ? null : record.get(field);
    if (value == null || !value.isIntegralNumber() || !value.canConvertToLong()) {
      throw invalid("invalid initial Open Barrier numeric field " + field);
    }
    return value.longValue();
  }

  private static String text(JsonNode record, String field) {
    final JsonNode value = record == null ? null : record.get(field);
    if (value == null || !value.isTextual() || value.textValue().isBlank()) {
      throw invalid("invalid initial Open Barrier source field " + field);
    }
    return value.textValue();
  }

  private static IllegalStateException invalid(String problem) {
    return new IllegalStateException("Local physical Open Barrier audit: " + problem);
  }
}
