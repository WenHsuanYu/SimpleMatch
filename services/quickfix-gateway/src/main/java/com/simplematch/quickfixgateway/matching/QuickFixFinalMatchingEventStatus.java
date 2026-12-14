package com.simplematch.quickfixgateway.matching;

import com.simplematch.config.delivery.CriticalConsumerProgressTracker;
import com.simplematch.config.delivery.DeliveryPosition;
import java.time.Clock;
import java.util.Map;
import java.util.Optional;

/** Holds Gateway final-event consumer state without treating an idle market as unhealthy. */
public final class QuickFixFinalMatchingEventStatus {
  private final CriticalConsumerProgressTracker progress;

  /** Creates status using the system UTC clock. */
  public QuickFixFinalMatchingEventStatus() {
    this(Clock.systemUTC());
  }

  /** Creates status using the supplied service clock. */
  public QuickFixFinalMatchingEventStatus(Clock clock) {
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

  /** Returns the exact record requiring an operator recovery, if the consumer is quarantined. */
  public Optional<DeliveryPosition> quarantinePosition() {
    return progress.quarantinePosition();
  }

  /** Marks one Kafka record pending before the Gateway plans durable FIX delivery. */
  public void recordPending(int partition, long offset, long recordTimestampUnixMs,
      long priorNext) {
    progress.recordPending(partition, offset, recordTimestampUnixMs, priorNext);
  }

  /** Records the processed record offset as the next Kafka position after acknowledgement. */
  public void recordCommitted(int partition, long offset) {
    progress.recordCommitted(partition, offset);
  }

  /** Marks an exact final-event record quarantined and no longer ready. */
  public void recordQuarantined(DeliveryPosition position) {
    progress.recordQuarantined(position);
  }

  /** Clears only the exact operator-recovered quarantine record. */
  public void recordRecovered(DeliveryPosition position) {
    progress.recordRecovered(position);
  }
}
