package com.simplematch.persistence.kafka;

import com.simplematch.config.delivery.CriticalConsumerProgressTracker;
import com.simplematch.config.delivery.DeliveryPosition;
import java.time.Clock;
import java.util.Map;
import java.util.Optional;

/** Holds the compact critical-consumer status consumed by readiness adapters. */
public final class PersistenceMatchingEventStatus {
  private final CriticalConsumerProgressTracker progress;

  /** Creates status using the system UTC clock. */
  public PersistenceMatchingEventStatus() {
    this(Clock.systemUTC());
  }

  /** Creates status using the supplied service clock. */
  public PersistenceMatchingEventStatus(Clock clock) {
    progress = new CriticalConsumerProgressTracker(clock);
  }

  /** Returns the next Kafka position to consume for each Matching partition. */
  public Map<Integer, Long> committedOffsets() {
    return progress.committedPositions();
  }

  /** Returns pending ages only for work at or beyond the verified durable next offsets. */
  public Map<Integer, Long> oldestUnprocessedAgeMillis(Map<Integer, Long> durableNext) {
    return progress.oldestUnprocessedAgeMillis(durableNext);
  }

  /** Returns the exact blocked location when an operator must resolve a quarantine. */
  public Optional<DeliveryPosition> quarantinePosition() {
    return progress.quarantinePosition();
  }

  /** Marks one Kafka record pending before Persistence applies it. */
  public void recordPending(int partition, long offset, long recordTimestampUnixMs,
      long priorNext) {
    progress.recordPending(partition, offset, recordTimestampUnixMs, priorNext);
  }

  /** Records the processed record offset as the next Kafka position after acknowledgement. */
  public void recordCommitted(int partition, long offset) {
    progress.recordCommitted(partition, offset);
  }

  /** Marks one exact Kafka position as quarantined and therefore not ready. */
  public void recordQuarantined(DeliveryPosition position) {
    progress.recordQuarantined(position);
  }

  /** Clears an operator-resolved quarantine without pretending the market has reopened. */
  public void recordRecovered(DeliveryPosition position) {
    progress.recordRecovered(position);
  }
}
