package com.simplematch.tradeledger.kafka;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds the final Matching Event critical-consumer policy for Trade Ledger. */
@ConfigurationProperties("simplematch.trade-ledger.matching-events")
public record MatchingEventConsumerProperties(
    @DefaultValue("false") boolean enabled,
    @DefaultValue("matching.events") String topic,
    @DefaultValue("3") int maximumAttempts,
    @DefaultValue(
            "Correct the Trade Ledger database, then resume the same topic partition and offset.")
        String recoveryInstructions,
    @DefaultValue("15s") Duration cursorVerificationTimeout) {
  /** Rejects non-deterministic retry, timeout, and topic settings during service startup. */
  public MatchingEventConsumerProperties {
    if (topic == null || topic.isBlank()) {
      throw new IllegalArgumentException("Trade Ledger matching-events topic is required");
    }
    if (maximumAttempts <= 0) {
      throw new IllegalArgumentException(
          "Trade Ledger matching-events maximum attempts must be positive");
    }
    if (recoveryInstructions == null || recoveryInstructions.isBlank()) {
      throw new IllegalArgumentException(
          "Trade Ledger matching-events recovery instructions are required");
    }
    if (cursorVerificationTimeout == null
        || cursorVerificationTimeout.isZero()
        || cursorVerificationTimeout.isNegative()) {
      throw new IllegalArgumentException(
          "Trade Ledger cursor verification timeout must be positive");
    }
  }
}
