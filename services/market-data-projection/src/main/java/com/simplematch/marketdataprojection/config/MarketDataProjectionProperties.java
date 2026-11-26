package com.simplematch.marketdataprojection.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Typed runtime configuration for rebuildable final-event market-data projection work. */
@ConfigurationProperties("simplematch.market-data-projection")
public record MarketDataProjectionProperties(
    MatchingEvents matchingEvents,
    MarketdataEvents marketdataEvents,
    Redis redis,
    Rebuild rebuild) {
  /** Normalizes independently deployable consumer, output, and cache configuration. */
  public MarketDataProjectionProperties {
    matchingEvents = matchingEvents == null ? MatchingEvents.defaults() : matchingEvents;
    marketdataEvents = marketdataEvents == null ? MarketdataEvents.defaults() : marketdataEvents;
    redis = redis == null ? Redis.defaults() : redis;
    rebuild = rebuild == null ? Rebuild.defaults() : rebuild;
  }

  /** Defines non-critical Matching Event consumption and delayed retry policy. */
  public record MatchingEvents(
      boolean enabled, String topic, int maximumAttempts, Duration retryDelay) {
    /** Validates a bounded delayed-retry configuration. */
    public MatchingEvents {
      if (topic == null || topic.isBlank() || maximumAttempts <= 0) {
        throw new IllegalArgumentException("market-data Matching Event configuration is invalid");
      }
      if (retryDelay == null || retryDelay.isNegative() || retryDelay.isZero()) {
        throw new IllegalArgumentException("market-data retry delay must be positive");
      }
    }

    private static MatchingEvents defaults() {
      return new MatchingEvents(false, "matching.events", 3, Duration.ofSeconds(5));
    }
  }

  /** Defines the topic persisted with each complete-snapshot CDC publication intent. */
  public record MarketdataEvents(String topic) {
    /** Validates the output topic independently of Matching Event consumption. */
    public MarketdataEvents {
      if (topic == null || topic.isBlank()) {
        throw new IllegalArgumentException("market-data output configuration is invalid");
      }
    }

    private static MarketdataEvents defaults() {
      return new MarketdataEvents("marketdata.events");
    }
  }

  /** Defines optional Redis materialization that may lag behind the durable projection. */
  public record Redis(boolean enabled, int refreshBatchSize, Duration refreshInterval) {
    /** Validates bounded asynchronous Redis repair settings. */
    public Redis {
      if (refreshBatchSize <= 0) {
        throw new IllegalArgumentException("market-data Redis refresh batch size must be positive");
      }
      if (refreshInterval == null || refreshInterval.isNegative() || refreshInterval.isZero()) {
        throw new IllegalArgumentException("market-data Redis refresh interval must be positive");
      }
    }

    private static Redis defaults() {
      return new Redis(false, 100, Duration.ofSeconds(5));
    }
  }

  /** Defines the separately authenticated operator seam for a projection replay reset. */
  public record Rebuild(boolean httpEnabled, String operatorToken) {
    /** Rejects an enabled reset endpoint without an externally supplied token. */
    public Rebuild {
      if (httpEnabled && (operatorToken == null || operatorToken.isBlank())) {
        throw new IllegalArgumentException(
            "market-data projection operatorToken is required when rebuild HTTP is enabled");
      }
    }

    private static Rebuild defaults() {
      return new Rebuild(false, "");
    }
  }
}
