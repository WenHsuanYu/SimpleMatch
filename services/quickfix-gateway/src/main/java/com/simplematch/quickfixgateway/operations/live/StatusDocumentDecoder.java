package com.simplematch.quickfixgateway.operations.live;

import com.simplematch.config.delivery.CriticalConsumerOperationalStatus;
import com.simplematch.quickfixgateway.operations.MatchingNativeCapacity;
import com.simplematch.quickfixgateway.operations.MatchingPartitionStatus;
import com.simplematch.quickfixgateway.operations.OperationalComponentState;
import com.simplematch.quickfixgateway.operations.RiskStatus;
import com.simplematch.quickfixgateway.operations.TradingIdentity;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import tools.jackson.databind.JsonNode;

/** Strictly decodes the internal status documents at the Gateway boundary. */
final class StatusDocumentDecoder {
  private StatusDocumentDecoder() {}

  static RiskStatus riskStatus(JsonNode root) {
    final TradingIdentity identity = camelCaseIdentity(
        StatusDocumentFields.requiredObject(root, "identity"));
    final boolean sessionClosed = StatusDocumentFields.requiredBoolean(root, "sessionClosed");
    return new RiskStatus(
        sessionClosed ? OperationalComponentState.DEGRADED : OperationalComponentState.READY,
        identity,
        StatusDocumentFields.requiredInstant(root, "observedAt"),
        sessionClosed ? "SESSION_CLOSED" : "READY");
  }

  static MatchingPartitionStatus matchingPartition(
      JsonNode root, int expectedPartition, long committedOffset, long endOffset) {
    final JsonNode admission = StatusDocumentFields.requiredObject(root, "admission");
    final int partition = StatusDocumentFields.requiredInt(admission, "partition_id");
    if (partition != expectedPartition) {
      throw new IllegalStateException("Matching partition identity does not match endpoint");
    }
    final long updatedAt = nativeIntegralLong(root, "updated_at_epoch_ms");
    final boolean recovered = StatusDocumentFields.requiredBoolean(admission, "recovery_complete");
    final String runtimeState = StatusDocumentFields.requiredText(root, "runtime_state");
    final String partitionState = StatusDocumentFields.requiredText(root, "partition_state");
    final boolean ready = "READY".equals(runtimeState) && "OPEN".equals(partitionState);
    // Preserve one Native-owned observation, validating every dimension before readiness.
    final MatchingNativeCapacity capacity = new MatchingNativeCapacity(
        nativeRing(root, "input_ring"), nativeRing(root, "output_ring"),
        requireNonNegative(root, "pending_inputs"),
        requireNonNegative(root, "pending_publications"),
        nativeIntegralLong(root, "pending_publications_capacity"));
    final boolean saturated = !capacity.hasHeadroom();
    final OperationalComponentState state = ready && !saturated
        ? OperationalComponentState.READY : OperationalComponentState.DEGRADED;
    final String reason = ready
        ? saturated ? "NATIVE_CAPACITY_SATURATED" : "READY"
        : runtimeState + "/" + partitionState;
    return new MatchingPartitionStatus(
        new MatchingPartitionStatus.OwnerRef(
            partition, StatusDocumentFields.requiredText(admission, "owner_id")),
        state,
        snakeCaseIdentity(StatusDocumentFields.requiredObject(admission, "identity")),
        new MatchingPartitionStatus.Progress(
            recovered, committedOffset, endOffset, Optional.of(capacity)),
        Instant.ofEpochMilli(updatedAt),
        reason);
  }

  private static MatchingNativeCapacity.Ring nativeRing(JsonNode document, String field) {
    final JsonNode ring = StatusDocumentFields.requiredObject(document, field);
    return new MatchingNativeCapacity.Ring(
        nativeIntegralLong(ring, "capacity"),
        nativeIntegralLong(ring, "occupancy"),
        nativeIntegralLong(ring, "high_watermark"));
  }

  private static long requireNonNegative(JsonNode document, String field) {
    final long value = nativeIntegralLong(document, field);
    if (value < 0) {
      throw new IllegalStateException("Negative Native pending metric: " + field);
    }
    return value;
  }

  private static long nativeIntegralLong(JsonNode document, String field) {
    return StatusDocumentFields.requiredLong(document, field);
  }

  static CriticalConsumerOperationalStatus consumerObservation(JsonNode root) {
    final boolean verified = root.hasNonNull("sourceTopicId");
    return new CriticalConsumerOperationalStatus(
        StatusDocumentFields.requiredBoolean(root, "quarantined"),
        verified ? StatusDocumentFields.longMap(root, "committedOffsets") : Map.of(),
        verified ? StatusDocumentFields.longMap(root, "oldestUnprocessedAgeMillis") : Map.of(),
        StatusDocumentFields.requiredInstant(root, "observedAt"),
        verified ? StatusDocumentFields.requiredText(root, "sourceTopicId") : null);
  }

  private static TradingIdentity camelCaseIdentity(JsonNode identity) {
    final JsonNode artifact = StatusDocumentFields.requiredObject(identity, "artifact");
    return new TradingIdentity(
        StatusDocumentFields.requiredText(identity, "tradingSessionId"),
        new TradingIdentity.ArtifactDescriptor(
            StatusDocumentFields.requiredText(artifact, "id"),
            StatusDocumentFields.requiredText(artifact, "contentSha256")),
        new TradingIdentity.SchemaVersions(
            StatusDocumentFields.requiredInt(identity, "commandSchemaVersion"),
            StatusDocumentFields.requiredInt(identity, "eventSchemaVersion")),
        StatusDocumentFields.requiredText(identity, "matchingAlgorithmVersion"),
        StatusDocumentFields.requiredText(identity, "matchingImageIdentity"));
  }

  private static TradingIdentity snakeCaseIdentity(JsonNode identity) {
    final JsonNode artifact = StatusDocumentFields.requiredObject(identity, "artifact");
    return new TradingIdentity(
        StatusDocumentFields.requiredText(identity, "trading_session_id"),
        new TradingIdentity.ArtifactDescriptor(
            StatusDocumentFields.requiredText(artifact, "id"),
            StatusDocumentFields.requiredText(artifact, "content_sha256")),
        new TradingIdentity.SchemaVersions(
            StatusDocumentFields.requiredInt(identity, "command_schema_version"),
            StatusDocumentFields.requiredInt(identity, "event_schema_version")),
        StatusDocumentFields.requiredText(identity, "matching_algorithm_version"),
        StatusDocumentFields.requiredText(identity, "matching_image_identity"));
  }
}
