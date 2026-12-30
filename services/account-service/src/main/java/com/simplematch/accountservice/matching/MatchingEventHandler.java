package com.simplematch.accountservice.matching;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;

/** Applies one Account-owned final Matching Event command before Kafka acknowledgment. */
@FunctionalInterface
public interface MatchingEventHandler {
  /** Applies Account effects using a verified Kafka read predecessor. */
  MatchingEventOutcome applyVerified(
      MatchingEventCommand command, ReadPosition position);
}
