package com.simplematch.riskservice.admission;

import static com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason.BACKLOG_EXCEEDED;
import static com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason.METRIC_INVALID;
import static com.simplematch.riskservice.admission.AdmissionBackpressureException.Reason.METRIC_STALE;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Rejects new admissions when the observed durable publication lag exceeds a bound. */
public final class CdcLagBackpressurePolicy implements BackpressurePolicy {

  private final CdcLagReader lagReader;
  private final Threshold threshold;
  private final Clock clock;

  /** Immutable lag and freshness threshold for one durable CDC delivery metric. */
  public record Threshold(String metricName, long maximumLag, Duration maximumMetricAge) {
    /** Rejects blank metric names, negative lag bounds, and non-positive max metric ages. */
    public Threshold {
      if (metricName == null || metricName.isBlank()) {
        throw new IllegalArgumentException("metricName must not be blank");
      }
      if (maximumLag < 0) {
        throw new IllegalArgumentException("maximumLag must not be negative");
      }
      Objects.requireNonNull(maximumMetricAge, "maximumMetricAge");
      if (maximumMetricAge.isNegative() || maximumMetricAge.isZero()) {
        throw new IllegalArgumentException("maximumMetricAge must be positive");
      }
    }
  }

  /** Creates a policy backed by a live CDC delivery-lag metric and explicit threshold. */
  public CdcLagBackpressurePolicy(CdcLagReader lagReader, Threshold threshold, Clock clock) {
    this.lagReader = Objects.requireNonNull(lagReader, "lagReader");
    this.threshold = Objects.requireNonNull(threshold, "threshold");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  @Override
  public void check() {
    final CdcLagSnapshot snapshot = lagReader.read(threshold.metricName());

    validateLag(snapshot);
    validateFreshness(snapshot);
  }

  private void validateLag(CdcLagSnapshot snapshot) {
    if (snapshot.lagEvents() > threshold.maximumLag()) {
      throw new AdmissionBackpressureException(
          BACKLOG_EXCEEDED, "CDC delivery lag exceeds the configured maximum.");
    }
  }

  private void validateFreshness(CdcLagSnapshot snapshot) {
    final Instant now = clock.instant();

    if (snapshot.updatedAt().isAfter(now)) {
      throw new AdmissionBackpressureException(
          METRIC_INVALID, "CDC lag metric timestamp is in the future");
    }

    final Duration metricAge = Duration.between(snapshot.updatedAt(), now);

    if (metricAge.compareTo(threshold.maximumMetricAge()) > 0) {
      throw new AdmissionBackpressureException(
          METRIC_STALE, "CDC lag metric is older than its permitted age");
    }
  }
}
