package com.simplematch.quickfixgateway.operations;

import java.util.Objects;

/** A durable quarantine witnessed independently of a failed complete observation. */
public final class KnownCriticalConsumerQuarantineException extends IllegalStateException {
  private final CriticalConsumer component;

  /** Keeps the original incomplete observation failure available for diagnostics. */
  public KnownCriticalConsumerQuarantineException(CriticalConsumer component, Throwable cause) {
    super("Durable critical consumer quarantine: " + Objects.requireNonNull(component), cause);
    this.component = component;
  }

  /** Returns the critical consumer whose durable state was confirmed quarantined. */
  public CriticalConsumer component() {
    return component;
  }
}
