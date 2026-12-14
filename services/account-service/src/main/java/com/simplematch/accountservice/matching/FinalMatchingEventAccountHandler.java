package com.simplematch.accountservice.matching;

import com.simplematch.config.delivery.KafkaMatchingReadCursor.ReadPosition;

/** Applies one Account-owned final Matching Event command before Kafka acknowledgment. */
@FunctionalInterface
public interface FinalMatchingEventAccountHandler {
  /** Applies all Account Authority effects for one Matching partition position. */
  FinalMatchingEventAccountOutcome apply(
      FinalMatchingEventAccountCommand command, int kafkaPartition, long kafkaOffset);

  /** Accepts a verified Kafka read predecessor, without changing the raw dense seam. */
  default FinalMatchingEventAccountOutcome applyVerified(
      FinalMatchingEventAccountCommand command, ReadPosition position) {
    throw new IllegalStateException("Account handler does not support verified Kafka delivery");
  }
}
