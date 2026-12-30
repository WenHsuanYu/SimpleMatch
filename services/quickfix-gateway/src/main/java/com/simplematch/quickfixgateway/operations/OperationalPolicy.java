package com.simplematch.quickfixgateway.operations;

import java.time.Duration;

/** Immutable policy for the Gateway's explicit trading-day operational authority. */
public record OperationalPolicy(
    AdmissionThresholds admission, boolean localBacklogProtection) {
  /** Creates a policy without Local-only backlog protection. */
  public OperationalPolicy(AdmissionThresholds admission) {
    this(admission, false);
  }

  /** Validates the nested admission policy group. */
  public OperationalPolicy {
    admission = OperationalStatusValidation.required(admission, "admission");
  }

  /** Preserves all thresholds while selecting Local backlog protection. */
  public OperationalPolicy withLocalBacklogProtection() {
    return new OperationalPolicy(admission, true);
  }

  /** Admission qualification streak, freshness, and backlog-age thresholds. */
  public record AdmissionThresholds(
      int requiredConsecutiveOpenEligibleChecks,
      Duration staleStatusAfter,
      Duration warningOldestEventAfter,
      Duration pauseOldestEventAfter) {
    /** Validates positive qualification streak and ordered nonnegative durations. */
    public AdmissionThresholds {
      requiredConsecutiveOpenEligibleChecks =
          OperationalStatusValidation.positive(
              requiredConsecutiveOpenEligibleChecks, "requiredConsecutiveOpenEligibleChecks");
      staleStatusAfter =
          OperationalStatusValidation.nonNegative(staleStatusAfter, "staleStatusAfter");
      warningOldestEventAfter =
          OperationalStatusValidation.nonNegative(
              warningOldestEventAfter, "warningOldestEventAfter");
      pauseOldestEventAfter =
          OperationalStatusValidation.nonNegative(pauseOldestEventAfter, "pauseOldestEventAfter");
      if (pauseOldestEventAfter.compareTo(warningOldestEventAfter) < 0) {
        throw new IllegalArgumentException(
            "pauseOldestEventAfter must be at least warningOldestEventAfter");
      }
    }
  }
}
