package com.simplematch.quickfixgateway.operations;

import com.simplematch.quickfixgateway.fix.AdmissionGate;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/** Adds best-effort diagnostic counters after a durable Gateway operation audit. */
public final class MeteredOperationAuditStore implements OperationAuditStore {
  private final OperationAuditStore durable;
  private final Map<OperationKey, AtomicLong> operationCounts = new HashMap<>();
  private final Map<TransitionKey, AtomicLong> transitionCounts = new HashMap<>();
  private AdmissionGate.State lastDurableGateState = AdmissionGate.State.PRE_OPEN;

  /** Wraps the authoritative audit without changing the admission decision. */
  public MeteredOperationAuditStore(
      OperationAuditStore durable, MeterRegistry registry) {
    this.durable = Objects.requireNonNull(durable, "durable");
    Objects.requireNonNull(registry, "registry");
    registerOperations(registry);
    registerExpectedTransitionsAtZero(registry);
  }

  @Override
  public synchronized void append(OperationAudit audit) {
    durable.append(audit);
    final AdmissionGate.State previous = lastDurableGateState;
    final AdmissionGate.State nextState = audit.decision().gateState();
    final GatewayOperation operation = audit.command().operation();
    final OperationOutcome outcome = audit.decision().outcome();
    // Update the diagnostic baseline even when Micrometer is down. Only the
    // preceding durable append may advance it; metric failure is not authority.
    lastDurableGateState = nextState;
    // No registry, logging or exporter callbacks inside the authority lock.
    operationCounts.get(new OperationKey(operation, nextState, outcome)).incrementAndGet();
    if (outcome == OperationOutcome.ACCEPTED && previous != nextState) {
      final AtomicLong count = transitionCounts.get(
          new TransitionKey(operation, previous, nextState));
      if (count != null) {
        count.incrementAndGet();
      }
    }
  }

  private record OperationKey(GatewayOperation operation, AdmissionGate.State state,
      OperationOutcome outcome) {}

  private record TransitionKey(GatewayOperation operation, AdmissionGate.State from,
      AdmissionGate.State to) {}

  private void registerOperations(MeterRegistry registry) {
    for (GatewayOperation operation : GatewayOperation.values()) {
      for (AdmissionGate.State state : AdmissionGate.State.values()) {
        for (OperationOutcome outcome : OperationOutcome.values()) {
          final AtomicLong count = new AtomicLong();
          operationCounts.put(new OperationKey(operation, state, outcome), count);
          try {
            FunctionCounter.builder("simplematch.gateway.operations", count, AtomicLong::get)
                .tags("operation", metricValue(operation), "state", metricValue(state),
                    "outcome", metricValue(outcome))
                .register(registry);
          } catch (RuntimeException telemetryFailure) {
            // Retain local accounting even if optional registration fails.
          }
        }
      }
    }
  }

  private static String metricValue(Enum<?> value) {
    return value.name().toLowerCase(Locale.ROOT);
  }

  /** Seed the finite legal Gate transitions so a first transition is visible after a scrape. */
  private void registerExpectedTransitionsAtZero(MeterRegistry registry) {
    for (AdmissionGate.State from : AdmissionGate.State.values()) {
      if (from == AdmissionGate.State.CLOSED) {
        continue;
      }
      if (from != AdmissionGate.State.OPEN) {
        registerTransition(registry, GatewayOperation.OPEN, from, AdmissionGate.State.OPEN);
      }
      if (from == AdmissionGate.State.OPEN) {
        registerTransition(registry, GatewayOperation.PAUSE_NEW_ORDERS,
            from, AdmissionGate.State.NEW_ORDERS_PAUSED);
      }
      if (from != AdmissionGate.State.MARKET_INTERRUPTED) {
        registerTransition(registry, GatewayOperation.INTERRUPT_MARKET,
            from, AdmissionGate.State.MARKET_INTERRUPTED);
      }
      registerTransition(registry, GatewayOperation.CLOSE_DAY,
          from, AdmissionGate.State.CLOSED);
    }
  }

  private void registerTransition(MeterRegistry registry, GatewayOperation operation,
      AdmissionGate.State from, AdmissionGate.State to) {
    final AtomicLong count = new AtomicLong();
    transitionCounts.put(new TransitionKey(operation, from, to), count);
    try {
      FunctionCounter.builder("simplematch.gateway.transitions", count, AtomicLong::get)
          .tags("operation", metricValue(operation),
              "from", metricValue(from), "to", metricValue(to))
          .register(registry);
    } catch (RuntimeException telemetryFailure) {
      // Optional instrumentation cannot prevent authority initialization.
    }
  }
}
