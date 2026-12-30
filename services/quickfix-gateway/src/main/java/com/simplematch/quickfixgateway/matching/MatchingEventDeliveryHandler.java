package com.simplematch.quickfixgateway.matching;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;

/** Application seam that durably accepts one decoded final Matching Event for QuickFIX delivery. */
@FunctionalInterface
public interface MatchingEventDeliveryHandler {
  /**
   * Persists the verified event and every required client-report intent before Kafka
   * acknowledgement.
   */
  DeliveryOutcome persistEvent(
      FinalMatchingEventDelivery delivery, ReadPosition position);
}
