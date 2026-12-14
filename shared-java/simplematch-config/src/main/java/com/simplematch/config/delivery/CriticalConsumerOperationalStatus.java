package com.simplematch.config.delivery;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/** Durable next positions from active read authority, and independent durable quarantine facts. */
public record CriticalConsumerOperationalStatus(
    boolean quarantined,
    Map<Integer, Long> committedOffsets,
    Map<Integer, Long> oldestUnprocessedAgeMillis,
    Instant observedAt,
    String sourceTopicId) {
  /** A null source topic ID means unverified, with no position or age claims. */
  public CriticalConsumerOperationalStatus {
    committedOffsets = Map.copyOf(Objects.requireNonNull(committedOffsets, "committedOffsets"));
    oldestUnprocessedAgeMillis =
        Map.copyOf(
            Objects.requireNonNull(
                oldestUnprocessedAgeMillis, "oldestUnprocessedAgeMillis"));
    Objects.requireNonNull(observedAt, "observedAt");
    if (sourceTopicId == null) {
      if (!committedOffsets.isEmpty() || !oldestUnprocessedAgeMillis.isEmpty()) {
        throw new IllegalArgumentException("Unverified Matching source cannot advertise progress");
      }
    } else if (sourceTopicId.isBlank() || committedOffsets.isEmpty()) {
      throw new IllegalArgumentException(
          "Verified Matching source must advertise durable progress");
    }
    committedOffsets.forEach(
        (partition, offset) -> requireNonNegative(partition, offset, "committedOffsets"));
    oldestUnprocessedAgeMillis.forEach(
        (partition, age) -> requireNonNegative(partition, age, "oldestUnprocessedAgeMillis"));
  }

  private static void requireNonNegative(Integer partition, Long value, String name) {
    if (partition == null || partition < 0 || value == null || value < 0) {
      throw new IllegalArgumentException(name + " must contain non-negative positions");
    }
  }
}
