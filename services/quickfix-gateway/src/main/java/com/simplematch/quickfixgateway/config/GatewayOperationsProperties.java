package com.simplematch.quickfixgateway.config;

import java.time.Duration;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds the single Gateway's Phase 1 operational admission safety policy. */
@ConfigurationProperties("simplematch.quickfix-gateway.operations")
public record GatewayOperationsProperties(
    @DefaultValue Admission admission,
    @DefaultValue Monitor monitor,
    @DefaultValue Http http) {
  /** Validates nested operational policy groups before the Gateway accepts commands. */
  public GatewayOperationsProperties {
    Objects.requireNonNull(admission, "admission");
    Objects.requireNonNull(monitor, "monitor");
    Objects.requireNonNull(http, "http");
  }

  /** Admission freshness and backlog thresholds. */
  public record Admission(
      @DefaultValue("3") int requiredConsecutiveOpenEligibleChecks,
      @DefaultValue("PT5S") Duration staleStatusAfter,
      @DefaultValue("PT30S") Duration warningOldestEventAfter,
      @DefaultValue("PT2M") Duration pauseOldestEventAfter) {
    /** Rejects nonpositive check counts, negative durations, or inverted backlog thresholds. */
    public Admission {
      if (requiredConsecutiveOpenEligibleChecks <= 0) {
        throw new IllegalArgumentException(
            "requiredConsecutiveOpenEligibleChecks must be positive");
      }
      if (staleStatusAfter == null
          || warningOldestEventAfter == null
          || pauseOldestEventAfter == null
          || staleStatusAfter.isNegative()
          || warningOldestEventAfter.isNegative()
          || pauseOldestEventAfter.isNegative()) {
        throw new IllegalArgumentException(
            "Gateway operation durations must exist and be nonnegative");
      }
      if (pauseOldestEventAfter.compareTo(warningOldestEventAfter) < 0) {
        throw new IllegalArgumentException(
            "pauseOldestEventAfter must be at least warningOldestEventAfter");
      }
    }
  }

  /** Background admission monitor schedule. */
  public record Monitor(
      @DefaultValue("true") boolean enabled,
      @DefaultValue("1000") long intervalMillis) {
    /** Rejects nonpositive monitor intervals. */
    public Monitor {
      if (intervalMillis <= 0) {
        throw new IllegalArgumentException("monitorIntervalMillis must be positive");
      }
    }
  }

  /** Authenticated internal HTTP operations endpoint settings. */
  public record Http(
      @DefaultValue("false") boolean enabled,
      String readToken,
      String controlToken) {
    /** Requires distinct nonblank operator tokens whenever HTTP operations are enabled. */
    public Http {
      if (enabled) {
        if (readToken == null || readToken.isBlank()) {
          throw new IllegalArgumentException(
              "readToken is required when HTTP operations are enabled");
        }
        if (controlToken == null || controlToken.isBlank()) {
          throw new IllegalArgumentException(
              "controlToken is required when HTTP operations are enabled");
        }
        if (readToken.equals(controlToken)) {
          throw new IllegalArgumentException(
              "readToken and controlToken must be distinct when HTTP operations are enabled");
        }
      }
    }
  }
}
