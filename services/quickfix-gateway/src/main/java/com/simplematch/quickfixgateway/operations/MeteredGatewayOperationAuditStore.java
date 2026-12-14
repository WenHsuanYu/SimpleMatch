package com.simplematch.quickfixgateway.operations;

import com.simplematch.quickfixgateway.fix.GatewayAdmissionGate;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/** Adds best-effort diagnostic counters after a durable Gateway operation audit. */
public final class MeteredGatewayOperationAuditStore implements GatewayOperationAuditStore {
  private final GatewayOperationAuditStore durable;
  private final Map<OperationKey, AtomicLong> operationCounts = new HashMap<>();
  private final Map<TransitionKey, AtomicLong> transitionCounts = new HashMap<>();
  private GatewayAdmissionGate.State lastDurableGateState = GatewayAdmissionGate.State.PRE_OPEN;

  /** Wraps the authoritative audit without changing the admission decision. */
  public MeteredGatewayOperationAuditStore(
      GatewayOperationAuditStore durable, MeterRegistry registry) {
    this.durable = Objects.requireNonNull(durable, "durable");
    Objects.requireNonNull(registry, "registry");
    registerOperations(registry);
    registerExpectedTransitionsAtZero(registry);
  }

  @Override
  public synchronized void append(GatewayOperationAudit audit) {
    durable.append(audit);
    final GatewayAdmissionGate.State previous = lastDurableGateState;
    // Update the diagnostic baseline even when Micrometer is down. Only the
    // preceding durable append may advance it; metric failure is not authority.
    lastDurableGateState = audit.gateState();
    // No registry, logging or exporter callbacks inside the authority lock.
    operationCounts.get(new OperationKey(
        audit.operation(), audit.gateState(), audit.outcome())).incrementAndGet();
    if (audit.outcome() == GatewayOperationOutcome.ACCEPTED
        && previous != audit.gateState()) {
      final AtomicLong count = transitionCounts.get(
          new TransitionKey(audit.operation(), previous, audit.gateState()));
      if (count != null) {
        count.incrementAndGet();
      }
    }
  }

  private record OperationKey(GatewayOperation operation, GatewayAdmissionGate.State state,
      GatewayOperationOutcome outcome) {}

  private record TransitionKey(GatewayOperation operation, GatewayAdmissionGate.State from,
      GatewayAdmissionGate.State to) {}

  private void registerOperations(MeterRegistry registry) {
    for (GatewayOperation operation : GatewayOperation.values()) {
      for (GatewayAdmissionGate.State state : GatewayAdmissionGate.State.values()) {
        for (GatewayOperationOutcome outcome : GatewayOperationOutcome.values()) {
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
    for (GatewayAdmissionGate.State from : GatewayAdmissionGate.State.values()) {
      if (from == GatewayAdmissionGate.State.CLOSED) {
        continue;
      }
      if (from != GatewayAdmissionGate.State.OPEN) {
        registerTransition(registry, GatewayOperation.OPEN, from, GatewayAdmissionGate.State.OPEN);
      }
      if (from == GatewayAdmissionGate.State.OPEN) {
        registerTransition(registry, GatewayOperation.PAUSE_NEW_ORDERS,
            from, GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
      }
      if (from != GatewayAdmissionGate.State.MARKET_INTERRUPTED) {
        registerTransition(registry, GatewayOperation.INTERRUPT_MARKET,
            from, GatewayAdmissionGate.State.MARKET_INTERRUPTED);
      }
      registerTransition(registry, GatewayOperation.CLOSE_DAY,
          from, GatewayAdmissionGate.State.CLOSED);
    }
  }

  private void registerTransition(MeterRegistry registry, GatewayOperation operation,
      GatewayAdmissionGate.State from, GatewayAdmissionGate.State to) {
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
