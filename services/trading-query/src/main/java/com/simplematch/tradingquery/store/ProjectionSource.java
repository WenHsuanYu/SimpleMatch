package com.simplematch.tradingquery.store;

/** Immutable Kafka provenance for one query projection fact. */
public record ProjectionSource(
    String topic, int partition, long offset, long observedAtUnixMs) {
  /** Validates the complete source identity before it reaches the durable inbox. */
  public ProjectionSource {
    if (topic == null || topic.isBlank()) {
      throw new IllegalArgumentException("Query projection source topic is required");
    }
    if (partition < 0) {
      throw new IllegalArgumentException("Query projection source partition must not be negative");
    }
    if (offset < 0) {
      throw new IllegalArgumentException("Query projection source offset must not be negative");
    }
    if (observedAtUnixMs < 0) {
      throw new IllegalArgumentException(
          "Query projection observation timestamp must not be negative");
    }
  }

  ProjectionPosition position() {
    return new ProjectionPosition(partition, offset, observedAtUnixMs);
  }
}
