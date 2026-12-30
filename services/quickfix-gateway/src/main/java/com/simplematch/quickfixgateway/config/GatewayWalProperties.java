package com.simplematch.quickfixgateway.config;

import java.time.Duration;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds bounded transaction timing settings for the Gateway durable intent store. */
@ConfigurationProperties("simplematch.quickfix-gateway.wal")
public record GatewayWalProperties(
    @DefaultValue("PT3S") Duration transactionTimeout) {
  private static final Duration MAX_TRANSACTION_TIMEOUT = Duration.ofMinutes(1);

  /** Validates a positive, bounded PostgreSQL local transaction timeout. */
  public GatewayWalProperties {
    Objects.requireNonNull(transactionTimeout, "transactionTimeout");
    if (transactionTimeout.isZero()
        || transactionTimeout.isNegative()
        || transactionTimeout.compareTo(MAX_TRANSACTION_TIMEOUT) > 0) {
      throw new IllegalArgumentException(
          "WAL transactionTimeout must be positive and at most 1 minute");
    }
  }
}
