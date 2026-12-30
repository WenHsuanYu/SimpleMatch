package com.simplematch.accountservice.config;

import java.time.LocalDate;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Binds tunable transaction timeouts and the required approved trading day for account-service. */
@ConfigurationProperties("simplematch.account-service")
public record AccountServiceProperties(
    @DefaultValue("8") int transactionTimeoutSeconds,
    @DefaultValue("2") int lockQueryTimeoutSeconds,
    LocalDate tradingDay) {
  /** Canonical service identifier emitted in event metadata. */
  public static final String SERVICE_NAME = "account-service";
  public static final int DEFAULT_TRANSACTION_TIMEOUT_SECONDS = 8;
  public static final int DEFAULT_LOCK_QUERY_TIMEOUT_SECONDS = 2;

  public AccountServiceProperties {
    if (transactionTimeoutSeconds <= 0) {
      throw new IllegalArgumentException("transactionTimeoutSeconds must be positive");
    }
    if (lockQueryTimeoutSeconds <= 0) {
      throw new IllegalArgumentException("lockQueryTimeoutSeconds must be positive");
    }
    Objects.requireNonNull(tradingDay, "simplematch.account-service.trading-day must be configured");
  }
}
