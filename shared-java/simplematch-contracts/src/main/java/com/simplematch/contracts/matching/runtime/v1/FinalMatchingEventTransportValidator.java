package com.simplematch.contracts.matching.runtime.v1;

import java.util.Arrays;
import java.util.Objects;

/** Validates transport identity shared by every {@code matching.events} Kafka consumer. */
public final class FinalMatchingEventTransportValidator {
  private FinalMatchingEventTransportValidator() {}

  /**
   * Requires the raw Kafka key and numeric partition to agree with one validated final event.
   *
   * @param recordKey raw Kafka record key
   * @param recordPartition numeric Kafka partition
   * @param envelope validated final Matching Event
   */
  public static void requireKafkaRecord(
      byte[] recordKey, int recordPartition, FinalMatchingEventEnvelope envelope) {
    final FinalMatchingEventEnvelope validated =
        Objects.requireNonNull(envelope, "envelope");
    if (recordKey == null || !Arrays.equals(validated.eventIdBytes(), recordKey)) {
      throw new IllegalArgumentException(
          "matching.events Kafka key must equal eventId bytes");
    }
    if (recordPartition != validated.event().getPartitionId()) {
      throw new IllegalArgumentException(
          "matching.events Kafka partition must equal partitionId");
    }
  }

  /**
   * Requires an event to originate from a partition of the selected Matching topology.
   *
   * <p>The common wire schema permits partition identifiers 0 through 14. Kafka consumers
   * additionally enforce the selected deployment's narrower physical partition range.
   *
   * @param recordKey raw Kafka record key
   * @param recordPartition physical Kafka partition
   * @param envelope validated final Matching Event
   * @param expectedPartitionCount number of partitions in the selected topology
   */
  public static void requireKafkaRecord(
      byte[] recordKey,
      int recordPartition,
      FinalMatchingEventEnvelope envelope,
      int expectedPartitionCount) {
    if (expectedPartitionCount != 5 && expectedPartitionCount != 15) {
      throw new IllegalArgumentException(
          "The selected Matching topology requires exactly 5 or 15 Kafka partitions");
    }
    requireKafkaRecord(recordKey, recordPartition, envelope);
    if (recordPartition < 0 || recordPartition >= expectedPartitionCount) {
      throw new IllegalArgumentException(
          "matching.events Kafka partition outside selected Matching topology");
    }
  }
}
