package com.simplematch.riskservice.operations;

import java.time.Instant;
import java.util.Objects;

/** Fresh Risk availability fact paired with its verified daily identity. */
public record OperationalStatus(
    OperationalIdentity identity, Instant observedAt, boolean sessionClosed) {
  /** Requires both identity and source observation time. */
  public OperationalStatus {
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(observedAt, "observedAt");
  }
}
