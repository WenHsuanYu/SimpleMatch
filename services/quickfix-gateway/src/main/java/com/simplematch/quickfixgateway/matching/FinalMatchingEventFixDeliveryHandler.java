package com.simplematch.quickfixgateway.matching;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;

/** Application boundary that durably accepts one final Matching Event for QuickFIX delivery. */
@FunctionalInterface
public interface FinalMatchingEventFixDeliveryHandler {
  /**
   * Persists the raw event and every required client-report intent before Kafka acknowledgement.
   */
  FinalMatchingEventFixDeliveryOutcome persist(
      FinalMatchingEventEnvelope envelope, int kafkaPartition, long kafkaOffset);

  /** Accepts a verified Kafka read predecessor, independently of the raw dense seam. */
  default FinalMatchingEventFixDeliveryOutcome persistVerified(
      FinalMatchingEventEnvelope envelope, ReadPosition position) {
    throw new IllegalStateException("Gateway handler does not support verified Kafka delivery");
  }
}
