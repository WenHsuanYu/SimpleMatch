package com.simplematch.quickfixgateway.config;

import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds the Gateway's critical final Matching Event delivery and retry policy. */
@ConfigurationProperties("simplematch.quickfix-gateway.final-matching-events")
public record GatewayMatchingEventProperties(
    @DefaultValue("false") boolean enabled,
    @DefaultValue("matching.events") String topic,
    @DefaultValue("quickfix-final-matching-events") String consumerGroup,
    @DefaultValue Delivery delivery) {
  /** Rejects incomplete critical-consumer configuration before the Gateway accepts traffic. */
  public GatewayMatchingEventProperties {
    requireText(topic, "final Matching Event topic");
    requireText(consumerGroup, "final Matching Event consumer group");
    Objects.requireNonNull(delivery, "final Matching Event delivery policy");
  }

  /** Retry, batching, and operator recovery guidance for final FIX report delivery. */
  public record Delivery(
      @DefaultValue("3") int maximumAttempts,
      @DefaultValue("100") int batchSize,
      @DefaultValue("1000") long retryDelayMillis,
      @DefaultValue(
              "Correct the Gateway durable delivery cause, then resume the same topic partition"
                  + " and offset.")
          String recoveryInstructions) {
    /** Rejects nonpositive retry settings or missing operator recovery guidance. */
    public Delivery {
      requireText(recoveryInstructions, "final Matching Event recovery instructions");
      if (maximumAttempts <= 0 || batchSize <= 0 || retryDelayMillis <= 0) {
        throw new IllegalArgumentException(
            "Gateway final Matching Event retry settings must be positive");
      }
    }
  }

  private static void requireText(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " is required");
    }
  }
}
