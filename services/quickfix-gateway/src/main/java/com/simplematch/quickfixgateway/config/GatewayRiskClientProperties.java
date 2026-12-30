package com.simplematch.quickfixgateway.config;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Bounded synchronous risk-client resilience settings. */
@ConfigurationProperties(
    prefix = "simplematch.quickfix-gateway.risk-client", ignoreUnknownFields = false)
public record GatewayRiskClientProperties(
    Integer deadlineMillis,
    @DefaultValue("PT5S") Duration shutdownGracePeriod,
    @DefaultValue Retry retry) {
  /** Creates settings with default shutdown grace period and native retry policy. */
  public GatewayRiskClientProperties(Integer deadlineMillis) {
    this(deadlineMillis, Duration.ofSeconds(5), Retry.defaults());
  }

  /** Defaults and validates the deadline, shutdown grace period, and native retry policy. */
  @ConstructorBinding
  public GatewayRiskClientProperties {
    deadlineMillis = deadlineMillis == null ? Integer.valueOf(1_500) : deadlineMillis;
    if (deadlineMillis <= 0) {
      throw new IllegalStateException(
          "QuickFIX gateway risk-client settings must use bounded positive values.");
    }
    shutdownGracePeriod =
        shutdownGracePeriod == null ? Duration.ofSeconds(5) : shutdownGracePeriod;
    if (shutdownGracePeriod.isNegative()) {
      throw new IllegalStateException(
          "QuickFIX gateway risk-client shutdownGracePeriod must not be negative.");
    }
    retry = retry == null ? Retry.defaults() : retry;
  }

  /** Native gRPC retry policy applied to idempotent Risk submission RPCs. */
  public record Retry(
      @DefaultValue("2.0") double maxAttempts,
      @DefaultValue("PT0.05S") Duration initialBackoff,
      @DefaultValue("PT0.05S") Duration maxBackoff,
      @DefaultValue("1.0") double backoffMultiplier,
      @DefaultValue("UNAVAILABLE") List<String> retryableStatusCodes) {
    /** Returns the default bounded retry policy. */
    public static Retry defaults() {
      return new Retry(
          2.0, Duration.ofMillis(50), Duration.ofMillis(50), 1.0, List.of("UNAVAILABLE"));
    }

    /** Validates retry parameters for gRPC methodConfig. */
    public Retry {
      Objects.requireNonNull(initialBackoff, "initialBackoff");
      Objects.requireNonNull(maxBackoff, "maxBackoff");
      retryableStatusCodes =
          retryableStatusCodes == null ? List.of("UNAVAILABLE") : List.copyOf(retryableStatusCodes);
      if (maxAttempts < 1.0
          || initialBackoff.isZero()
          || initialBackoff.isNegative()
          || maxBackoff.compareTo(initialBackoff) < 0
          || backoffMultiplier < 1.0
          || retryableStatusCodes.isEmpty()) {
        throw new IllegalStateException(
            "QuickFIX gateway risk-client retry policy is invalid.");
      }
    }
  }
}
