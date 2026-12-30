package com.simplematch.quickfixgateway.operations;

import java.util.Objects;

/** Classifies internal observation failures with a stable audit reason code. */
public final class ObservationCollectionFailureException extends IllegalStateException {
  private static final long serialVersionUID = 1L;
  private final String reasonCode;

  /** Creates a classified failure carrying a stable internal operator/audit reason code. */
  public ObservationCollectionFailureException(String reasonCode, String message) {
    super(message);
    if (reasonCode == null || reasonCode.isBlank()) {
      throw new IllegalArgumentException("reasonCode must not be blank");
    }
    this.reasonCode = reasonCode;
  }

  /** Returns the stable internal reason code for audit and operator triage. */
  public String reasonCode() {
    return reasonCode;
  }

  /** Finds the first classified failure in a throwable chain, or falls back to the default. */
  public static String reasonCodeOrDefault(Throwable failure, String defaultReason) {
    Objects.requireNonNull(defaultReason, "defaultReason");
    Throwable current = failure;
    while (current != null) {
      if (current instanceof ObservationCollectionFailureException classified) {
        return classified.reasonCode();
      }
      current = current.getCause();
    }
    return defaultReason;
  }
}
