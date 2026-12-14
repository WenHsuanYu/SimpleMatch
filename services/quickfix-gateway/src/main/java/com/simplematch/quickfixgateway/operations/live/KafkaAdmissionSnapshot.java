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
    Instant observedAt,
    String commandTopicId,
    String eventsTopicId,
    Instant startedAt) {
  /** Defensively owns all topology and progress maps. */
  public KafkaAdmissionSnapshot {
    if (commandPartitionCount <= 0 || eventPartitionCount <= 0) {
      throw new IllegalArgumentException("Kafka partition counts must be positive");
    }
    commandEndOffsets = Map.copyOf(commandEndOffsets);
    matchingCommittedOffsets = Map.copyOf(matchingCommittedOffsets);
    Objects.requireNonNull(observedAt, "observedAt");
    commandTopicId = requiredTopicId(commandTopicId, "commandTopicId");
    eventsTopicId = requiredTopicId(eventsTopicId, "eventsTopicId");
    Objects.requireNonNull(startedAt, "startedAt");
    if (observedAt.isBefore(startedAt)) {
      throw new IllegalArgumentException("Kafka observation completed before it started");
    }
  }

  private static String requiredTopicId(String topicId, String name) {
    if (topicId == null || topicId.isBlank()) {
      throw new IllegalArgumentException(name + " must identify a Kafka topic generation");
    }
    return topicId;
  }
}
