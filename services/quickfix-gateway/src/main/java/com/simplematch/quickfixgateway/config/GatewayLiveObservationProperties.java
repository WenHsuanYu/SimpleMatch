package com.simplematch.quickfixgateway.config;

import java.net.URI;
import java.time.Duration;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds bounded internal endpoints used by live admission observation. */
@ConfigurationProperties("simplematch.quickfix-gateway.live-observation")
public record GatewayLiveObservationProperties(
    @DefaultValue("false") boolean enabled,
    @DefaultValue("PT1S") Duration requestTimeout,
    @DefaultValue("PT3S") Duration collectionTimeout,
    @DefaultValue("1000") long intervalMillis,
    @DefaultValue Endpoints endpoints) {
  /** Validates positive, ordered request and whole-collection time limits. */
  public GatewayLiveObservationProperties {
    Objects.requireNonNull(requestTimeout, "requestTimeout");
    Objects.requireNonNull(collectionTimeout, "collectionTimeout");
    Objects.requireNonNull(endpoints, "endpoints");
    if (requestTimeout.isZero()
        || requestTimeout.isNegative()
        || collectionTimeout.isZero()
        || collectionTimeout.isNegative()
        || collectionTimeout.compareTo(requestTimeout) <= 0
        || intervalMillis <= 0) {
      throw new IllegalArgumentException(
          "Observation timeouts and interval must be positive. "
              + "Collection timeout must exceed request timeout");
    }
  }

  /** Internal HTTP sources for Risk, Matching, and critical consumer facts. */
  public record Endpoints(
      @DefaultValue("http://risk-service:8080/internal/operational-status") String risk,
      @DefaultValue("http://matching-%d.matching-headless:8081/runtime-metrics.json")
          String matchingTemplate,
      @DefaultValue("http://account-service:8080/internal/critical-consumer-status")
          String account,
      @DefaultValue("http://trade-ledger:8080/internal/critical-consumer-status")
          String tradeLedger) {
    /** Requires every endpoint and the fixed-partition Matching URL template. */
    public Endpoints {
      risk = required(risk, "risk");
      matchingTemplate = required(matchingTemplate, "matchingTemplate");
      account = required(account, "account");
      tradeLedger = required(tradeLedger, "tradeLedger");
      if (!matchingTemplate.contains("%d")) {
        throw new IllegalArgumentException(
            "matchingTemplate must contain a decimal partition placeholder");
      }
      requireHttpScheme(risk, "risk");
      requireHttpScheme(matchingTemplate.replace("%d", "0"), "matchingTemplate");
      requireHttpScheme(account, "account");
      requireHttpScheme(tradeLedger, "tradeLedger");
    }
  }

  private static String required(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }

  private static void requireHttpScheme(String value, String name) {
    final URI uri = URI.create(value);
    final String scheme = uri.getScheme();
    if (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme)) {
      throw new IllegalArgumentException(name + " must use http or https scheme");
    }
  }
}
