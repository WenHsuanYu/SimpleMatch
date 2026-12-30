package com.simplematch.quickfixgateway.operations.live;

import com.simplematch.quickfixgateway.operations.KafkaStatus;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * One Kafka control-plane sample of topic topology and durable Matching command progress.
 * Matching offsets are acknowledged command-group positions, not native commit candidates.
 */
public record KafkaAdmissionSnapshot(
    KafkaStatus.TopicTopology topology,
    Offsets offsets,
    Instant startedAt,
    Instant observedAt) {
  /** Validates topic generation identities, offsets, and monotonic observation timestamps. */
  public KafkaAdmissionSnapshot {
    Objects.requireNonNull(topology, "topology");
    if (topology.commandTopicId() == null || topology.eventTopicId() == null) {
      throw new IllegalArgumentException(
          "Kafka admission snapshot requires verified command and event topic generations");
    }
    Objects.requireNonNull(offsets, "offsets");
    Objects.requireNonNull(startedAt, "startedAt");
    Objects.requireNonNull(observedAt, "observedAt");
    if (observedAt.isBefore(startedAt)) {
      throw new IllegalArgumentException("Kafka observation completed before it started");
    }
  }

  /** Immutable command-end and committed Matching consumer-group offsets per partition. */
  public record Offsets(
      Map<Integer, Long> commandEndOffsets, Map<Integer, Long> matchingCommittedOffsets) {
    /** Defensively copies both offset maps. */
    public Offsets {
      commandEndOffsets = Map.copyOf(commandEndOffsets);
      matchingCommittedOffsets = Map.copyOf(matchingCommittedOffsets);
    }
  }
}
