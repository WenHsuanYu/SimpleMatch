package com.simplematch.quickfixgateway.operations.live;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * One Kafka control-plane sample of topic topology and durable Matching command progress.
 * Matching offsets are acknowledged command-group positions, not native commit candidates.
 */
public record KafkaAdmissionSnapshot(
    int commandPartitionCount,
    int eventPartitionCount,
    Map<Integer, Long> commandEndOffsets,
    Map<Integer, Long> matchingCommittedOffsets,
    Instant observedAt) {
  /** Defensively owns all topology and progress maps. */
  public KafkaAdmissionSnapshot {
    if (commandPartitionCount <= 0 || eventPartitionCount <= 0) {
      throw new IllegalArgumentException("Kafka partition counts must be positive");
    }
    commandEndOffsets = Map.copyOf(commandEndOffsets);
    matchingCommittedOffsets = Map.copyOf(matchingCommittedOffsets);
    Objects.requireNonNull(observedAt, "observedAt");
  }
}
