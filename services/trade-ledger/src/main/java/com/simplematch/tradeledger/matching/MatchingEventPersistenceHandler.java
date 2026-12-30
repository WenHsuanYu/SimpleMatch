package com.simplematch.tradeledger.matching;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;
import com.simplematch.contracts.matching.runtime.v1.FinalMatchingEventEnvelope;

/** Applies one validated final Matching Event before its Kafka offset may be acknowledged. */
@FunctionalInterface
public interface MatchingEventPersistenceHandler {
  /** Persists local final-event effects using a verified Kafka read predecessor. */
  MatchingEventPersistenceOutcome persistVerified(
      FinalMatchingEventEnvelope envelope, ReadPosition position);
}
