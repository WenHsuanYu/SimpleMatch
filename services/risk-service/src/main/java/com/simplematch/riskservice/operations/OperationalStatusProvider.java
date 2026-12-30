package com.simplematch.riskservice.operations;

import java.time.Clock;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** Supplies fresh Risk observations over one startup-verified daily identity. */
public final class OperationalStatusProvider {
  private final OperationalIdentity identity;
  private final Clock clock;
  private final BooleanSupplier sessionClosed;

  /** Creates a provider backed by durable close-barrier state for restart-safe admission. */
  public OperationalStatusProvider(
      OperationalIdentity identity, Clock clock, BooleanSupplier sessionClosed) {
    this.identity = Objects.requireNonNull(identity, "identity");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.sessionClosed = Objects.requireNonNull(sessionClosed, "sessionClosed");
  }

  /** Returns the current Risk operational fact. */
  public OperationalStatus current() {
    return new OperationalStatus(identity, clock.instant(), sessionClosed.getAsBoolean());
  }
}
