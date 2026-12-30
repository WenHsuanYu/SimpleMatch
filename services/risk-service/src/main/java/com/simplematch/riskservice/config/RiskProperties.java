package com.simplematch.riskservice.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Typed operational configuration owned by risk-service.
 *
 * @param admission admission safety-bound configuration
 * @param accountClient outbound Account gRPC client timeout and shutdown settings
 * @param pendingRecovery scheduled pending-admission retry settings
 */
@ConfigurationProperties("simplematch.risk-service")
public record RiskProperties(
    @DefaultValue AdmissionProperties admission,
    @DefaultValue AccountClientProperties accountClient,
    @DefaultValue PendingRecoveryProperties pendingRecovery) {

  /** Convenience constructor with default account-client and pending-recovery settings. */
  public RiskProperties(AdmissionProperties admission) {
    this(admission, AccountClientProperties.defaults(), PendingRecoveryProperties.defaults());
  }

  /** Applies defensive validation after Spring property binding. */
  @ConstructorBinding
  public RiskProperties {
    admission = admission == null ? AdmissionProperties.defaults() : admission;
    accountClient = accountClient == null ? AccountClientProperties.defaults() : accountClient;
    pendingRecovery =
        pendingRecovery == null ? PendingRecoveryProperties.defaults() : pendingRecovery;
  }

  /**
   * Admission backpressure settings.
   *
   * @param cdcBackpressureEnabled whether admission consumes the live CDC delivery-lag safety gate
   * @param cdcMetricName durable CDC metric identity
   * @param maximumCdcLagEvents largest permitted durable event backlog
   * @param maximumMetricAge longest permitted time since metric refresh
   */
  public record AdmissionProperties(
      @DefaultValue("true") boolean cdcBackpressureEnabled,
      @DefaultValue("matching.commands") String cdcMetricName,
      @DefaultValue("10000") long maximumCdcLagEvents,
      @DefaultValue("30s") Duration maximumMetricAge) {

    /** Validates operational safety settings. */
    public AdmissionProperties {
      if (cdcMetricName == null || cdcMetricName.isBlank()) {
        throw new IllegalArgumentException("cdcMetricName must not be blank");
      }
      if (maximumCdcLagEvents < 0) {
        throw new IllegalArgumentException("maximumCdcLagEvents must not be negative");
      }
      requirePositive(maximumMetricAge, "maximumMetricAge");
    }

    private static AdmissionProperties defaults() {
      return new AdmissionProperties(true, "matching.commands", 10_000L, Duration.ofSeconds(30));
    }
  }

  /** Outbound Account reservation gRPC client settings. */
  public record AccountClientProperties(
      @DefaultValue("2s") Duration deadline,
      @DefaultValue("5s") Duration shutdownGracePeriod) {

    /** Validates positive client deadline and non-negative shutdown grace period. */
    public AccountClientProperties {
      requirePositive(deadline, "accountClient.deadline");
      if (shutdownGracePeriod == null || shutdownGracePeriod.isNegative()) {
        throw new IllegalArgumentException("accountClient.shutdownGracePeriod must not be negative");
      }
    }

    /** Returns default Account client settings. */
    public static AccountClientProperties defaults() {
      return new AccountClientProperties(Duration.ofSeconds(2), Duration.ofSeconds(5));
    }
  }

  /** Scheduled recovery settings for unresolved pending admissions. */
  public record PendingRecoveryProperties(
      @DefaultValue("30s") Duration age,
      @DefaultValue("100") int batchSize,
      @DefaultValue("30s") Duration interval) {

    /** Validates positive age, batch size, and polling interval. */
    public PendingRecoveryProperties {
      requirePositive(age, "pendingRecovery.age");
      if (batchSize <= 0) {
        throw new IllegalArgumentException("pendingRecovery.batchSize must be positive");
      }
      requirePositive(interval, "pendingRecovery.interval");
    }

    /** Returns default pending-admission recovery settings. */
    public static PendingRecoveryProperties defaults() {
      return new PendingRecoveryProperties(Duration.ofSeconds(30), 100, Duration.ofSeconds(30));
    }
  }

  private static void requirePositive(Duration value, String name) {
    if (value == null || value.isNegative() || value.isZero()) {
      throw new IllegalArgumentException(name + " must be positive");
    }
  }
}
