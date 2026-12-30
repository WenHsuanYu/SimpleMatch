package com.simplematch.tradingquery.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Runtime ownership and delivery settings for query projections. */
@ConfigurationProperties("simplematch.trading-query")
public record TradingQueryProperties(
    @DefaultValue MatchingEvents matchingEvents,
    @DefaultValue AccountLifecycle accountLifecycle,
    @DefaultValue("") String tradingDay,
    @DefaultValue("5") int readTransactionTimeoutSeconds) {
  /** Convenience constructor using the default read transaction timeout. */
  public TradingQueryProperties(
      MatchingEvents matchingEvents,
      AccountLifecycle accountLifecycle,
      String tradingDay) {
    this(matchingEvents, accountLifecycle, tradingDay, 5);
  }

  /** Applies safe local defaults while keeping each source independently configurable. */
  @ConstructorBinding
  public TradingQueryProperties {
    matchingEvents = matchingEvents == null ? MatchingEvents.defaults() : matchingEvents;
    accountLifecycle = accountLifecycle == null ? AccountLifecycle.defaults() : accountLifecycle;
    tradingDay = tradingDay == null ? "" : tradingDay;
    if (readTransactionTimeoutSeconds <= 0) {
      throw new IllegalArgumentException(
          "query readTransactionTimeoutSeconds must be positive");
    }
  }

  /** Defines the final Matching Event consumer group. */
  public record MatchingEvents(
      @DefaultValue("false") boolean enabled,
      @DefaultValue("matching.events") String topic,
      @DefaultValue("query-service-matching-events") String consumerGroup,
      @DefaultValue("15s") Duration cursorVerificationTimeout) {
    /** Convenience constructor using the default cursor verification timeout. */
    public MatchingEvents(boolean enabled, String topic, String consumerGroup) {
      this(enabled, topic, consumerGroup, Duration.ofSeconds(15));
    }

    /** Validates the Matching Event source identity and cursor timeout. */
    @ConstructorBinding
    public MatchingEvents {
      requireText(topic, "query Matching Event topic");
      requireText(consumerGroup, "query Matching Event consumer group");
      if (cursorVerificationTimeout == null
          || cursorVerificationTimeout.isZero()
          || cursorVerificationTimeout.isNegative()) {
        throw new IllegalArgumentException(
            "query Matching Event cursor verification timeout must be positive");
      }
    }

    private static MatchingEvents defaults() {
      return new MatchingEvents(
          false, "matching.events", "query-service-matching-events", Duration.ofSeconds(15));
    }
  }

  /** Defines the Account lifecycle fact consumer group. */
  public record AccountLifecycle(
      @DefaultValue("false") boolean enabled,
      @DefaultValue("account.lifecycle") String topic,
      @DefaultValue("query-service-account-lifecycle") String consumerGroup) {
    /** Validates the Account lifecycle source identity. */
    public AccountLifecycle {
      requireText(topic, "query Account lifecycle topic");
      requireText(consumerGroup, "query Account lifecycle consumer group");
    }

    private static AccountLifecycle defaults() {
      return new AccountLifecycle(
          false, "account.lifecycle", "query-service-account-lifecycle");
    }
  }

  private static void requireText(String value, String fieldName) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(fieldName + " must not be blank");
    }
  }
}
