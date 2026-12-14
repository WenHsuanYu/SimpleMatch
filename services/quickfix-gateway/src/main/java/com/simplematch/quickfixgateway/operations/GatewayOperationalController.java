package com.simplematch.quickfixgateway.operations;

import com.simplematch.quickfixgateway.fix.GatewayAdmissionGate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Application authority for one Gateway's trading-day admission operations.
 *
 * <p>It deliberately accepts only {@link TradingSystemObservation}; infrastructure adapters own
 * Kubernetes, Kafka, and service-specific client calls. A safe recovery never opens the gate by
 * itself: only {@link #open(String, String)} may do that after fresh ready checks.
 *
 * <p>The admission gate is process-local state and the audit store is durable evidence rather than
 * authoritative trading state, so this controller does not create a database transaction around
 * operational decisions or remote Risk calls.
 */
public final class GatewayOperationalController {
  private static final Logger LOGGER = LoggerFactory.getLogger(GatewayOperationalController.class);
  private static final int MAX_LOGGED_PROTECTION_REASONS = 32;
  private final Object stateLock = new Object();
  private final GatewayAdmissionGate admissionGate;
  private final TradingSystemStatusEvaluator statusEvaluator;
  private final GatewayOperationalState operationalState;
  private final GatewayAdmissionAutomation automation;
  private final GatewayOperationAuditRecorder auditRecorder;
  private final Clock clock;
  private final Duration riskIdentityMaxAge;

  /** Creates the single-process Gateway operational authority. */
  public GatewayOperationalController(
      GatewayAdmissionGate admissionGate,
      TradingSystemStatusEvaluator statusEvaluator,
      GatewayOperationalPolicy policy,
      GatewayOperationAuditStore auditStore,
      TradingSessionClosePort tradingSessionClosePort,
      Clock clock) {
    this(admissionGate, statusEvaluator, policy, auditStore, tradingSessionClosePort, clock,
        Optional.empty());
  }

  // Explicit policy seam for comparing source-aligned regression traces.
  GatewayOperationalController(
      GatewayAdmissionGate admissionGate,
      TradingSystemStatusEvaluator statusEvaluator,
      GatewayOperationalPolicy policy,
      GatewayOperationAuditStore auditStore,
      TradingSessionClosePort tradingSessionClosePort,
      Clock clock,
      Optional<GatewayBacklogPolicy> backlogPolicy) {
    this.admissionGate = admissionGate;
    this.statusEvaluator = statusEvaluator;
    this.operationalState = new GatewayOperationalState(
        statusEvaluator.expectedPartitionCount(), policy.staleStatusAfter(), backlogPolicy);
    this.auditRecorder = new GatewayOperationAuditRecorder(auditStore);
    this.automation =
        new GatewayAdmissionAutomation(
            admissionGate, policy, auditRecorder, tradingSessionClosePort);
    this.clock = clock;
    this.riskIdentityMaxAge = policy.staleStatusAfter();
  }

  /** Creates the Local controller with bounded progress-aware admission. */
  public static GatewayOperationalController local(
      GatewayAdmissionGate admissionGate,
      TradingSystemStatusEvaluator statusEvaluator,
      GatewayOperationalPolicy policy,
      GatewayOperationAuditStore auditStore,
      TradingSessionClosePort tradingSessionClosePort,
      Clock clock) {
    return new GatewayOperationalController(admissionGate, statusEvaluator, policy,
        auditStore, tradingSessionClosePort, clock, Optional.of(GatewayBacklogPolicy.local()));
  }

  /** Rejects schedules outside the component-supported Local observation envelope. */
  public static void validateLocalObservationTiming(
      Duration collectionTimeout, Duration interval, Duration requestTimeout,
      Duration freshness) {
    final GatewayBacklogPolicy backlog = GatewayBacklogPolicy.local();
    final Duration maximumAge = collectionTimeout.multipliedBy(2).plus(interval);
    // The RF1/RF3 component traces drained in at most 3.015s. Reserve 3.5s for
    // physical drain, the complete Kafka request for measurement uncertainty,
    // and a full observation cycle after drain, irrespective of collection count.
    final Duration maximumDrainObservationAge =
        requestTimeout.plus(Duration.ofMillis(3500)).plus(maximumAge);
    if (maximumAge.compareTo(freshness) >= 0
        || maximumAge.compareTo(backlog.stallAfter()) >= 0
        || maximumDrainObservationAge.compareTo(backlog.continuousBacklogAfter()) >= 0) {
      throw new IllegalArgumentException(
          "Live observation and drain bounds must fit within admission deadlines");
    }
  }

  /**
   * Records one fresh adapter observation and applies any required automatic safety action.
   *
   * @return the domain readiness decision produced from this fresh observation
   */
  public TradingSystemStatus report(TradingSystemObservation observation) {
    return withProtectionLog(protection -> {
      final Instant now = protection.now;
      protection.preservePrevious();
      final TradingSystemStatus status = operationalState.report(
          observation, statusEvaluator, now,
          protection.before == GatewayAdmissionGate.State.OPEN);
      try {
        automation.apply(status, now);
      } finally {
        protection.capture(status, observation);
      }
      return status;
    });
  }

  /** Fails closed immediately when the required complete live collection is unavailable. */
  public TradingSystemStatus reportCollectionFailure() {
    return withProtectionLog(protection -> {
      final Instant now = protection.now;
      protection.preservePrevious();
      operationalState.invalidateCollection();
      final TradingSystemStatus status = operationalState.current(statusEvaluator, now);
      try {
        automation.apply(status, now);
      } finally {
        protection.capture(status, null);
      }
      return status;
    });
  }

  /** Interrupts on confirmed durable quarantine even when other observations have failed. */
  public void interruptForDurableQuarantine(CriticalConsumer component) {
    withProtectionLog(protection -> {
      Objects.requireNonNull(component, "component");
      final Instant now = protection.now;
      protection.preservePrevious();
      operationalState.markDurableQuarantine(component, now);
      final GatewayAdmissionGate.State previous = protection.before;
      if (previous == GatewayAdmissionGate.State.CLOSED) {
        return null;
      }
      admissionGate.interruptMarket();
      if (previous != GatewayAdmissionGate.State.MARKET_INTERRUPTED) {
        final TradingSystemStatus status = operationalState.current(statusEvaluator, now);
        try {
          auditRecorder.recordAutomatic(
              GatewayOperation.INTERRUPT_MARKET, status.reasons().getFirst(),
              admissionGate.state(), status, now);
        } finally {
          protection.capture(status, null);
        }
      }
      return null;
    });
  }

  /** Records a fresh Risk-owned close target without granting new-order admission. */
  void rememberRiskStatusForClose(RiskStatus risk) {
    synchronized (stateLock) {
      Objects.requireNonNull(risk, "risk");
      final Instant now = clock.instant();
      if (risk.state() != OperationalComponentState.READY
          || risk.observedAt().isAfter(now)
          || risk.observedAt().isBefore(now.minus(riskIdentityMaxAge))) {
        throw new IllegalStateException("Risk close identity is not fresh and ready");
      }
      operationalState.rememberRiskIdentityForClose(risk.identity());
    }
  }

  /**
   * Reassesses the latest observation for staleness, session close, and pending close retry.
   *
   * @return the current domain readiness decision after automatic protection is applied
   */
  public TradingSystemStatus monitor() {
    return withProtectionLog(protection -> {
      final Instant now = protection.now;
      final TradingSystemStatus status = currentStatus(now);
      try {
        automation.monitor(status, now);
      } finally {
        protection.capture(status, null);
      }
      return status;
    });
  }

  /** Returns the current readiness status without creating side effects or an audit record. */
  public GatewayOperationResult status() {
    synchronized (stateLock) {
      final Instant now = clock.instant();
      final TradingSystemStatus status = currentStatus(now);
      return new GatewayOperationResult(
          GatewayOperation.STATUS, true, admissionGate.state(), "STATUS", status, now);
    }
  }

  /** Internal source progress diagnostics; never an alternate admission authority. */
  MatchingSourceProgressHistory.Snapshot matchingProgress() {
    synchronized (stateLock) {
      return operationalState.matchingProgress(clock.instant());
    }
  }

  /** Attempts an explicit operator open after the configured number of fresh ready checks. */
  public GatewayOperationResult open(String actor, String reason) {
    return withProtectionLog(protection -> {
      final GatewayOperationalCommand command =
          new GatewayOperationalCommand(GatewayOperation.OPEN, actor, reason);
      final Instant now = protection.now;
      final TradingSystemStatus status = operationalState.current(statusEvaluator, now);
      final var current = currentStatus(now);
      try {
        automation.apply(current, now);
      } finally {
        protection.capture(current, null);
      }
      final boolean accepted =
          status.isOpenEligible()
              && operationalState.consecutiveOpenEligibleChecks()
                  >= automation.requiredConsecutiveOpenEligibleChecks()
              && admissionGate.open();
      if (accepted) {
        operationalState.pinOpenedSource();
      }
      final String outcomeReason =
          accepted
              ? "OPENED"
              : GatewayOpenRejections.reason(
                  admissionGate.state(),
                  status,
                  operationalState.consecutiveOpenEligibleChecks(),
                  automation.requiredConsecutiveOpenEligibleChecks());
      auditRecorder.record(command, accepted, admissionGate.state(), status, now);
      return new GatewayOperationResult(
          GatewayOperation.OPEN, accepted, admissionGate.state(), outcomeReason, status, now);
    });
  }

  /** Pauses only new orders while retaining cancellation admission in an active session. */
  public GatewayOperationResult pauseNewOrders(String actor, String reason) {
    synchronized (stateLock) {
      final GatewayOperationalCommand command =
          new GatewayOperationalCommand(GatewayOperation.PAUSE_NEW_ORDERS, actor, reason);
      final Instant now = clock.instant();
      final TradingSystemStatus status = operationalState.current(statusEvaluator, now);
      final GatewayAdmissionGate.State before = admissionGate.state();
      if (!automation.closeIfDue(status, now)) {
        admissionGate.pauseNewOrders(command.reason());
      }
      final boolean accepted =
          admissionGate.state() == GatewayAdmissionGate.State.NEW_ORDERS_PAUSED;
      auditRecorder.record(command, accepted, admissionGate.state(), status, now);
      return new GatewayOperationResult(
          GatewayOperation.PAUSE_NEW_ORDERS,
          accepted,
          admissionGate.state(),
          accepted ? "NEW_ORDERS_PAUSED" : before.name(),
          status,
          now);
    }
  }

  /**
   * Interrupts new-order and cancellation admission because an operator has found an integrity
   * risk.
   */
  public GatewayOperationResult interruptMarket(String actor, String reason) {
    synchronized (stateLock) {
      final GatewayOperationalCommand command =
          new GatewayOperationalCommand(GatewayOperation.INTERRUPT_MARKET, actor, reason);
      final Instant now = clock.instant();
      final TradingSystemStatus status = operationalState.current(statusEvaluator, now);
      if (!automation.closeIfDue(status, now)) {
        admissionGate.interruptMarket();
      }
      final boolean accepted =
          admissionGate.state() == GatewayAdmissionGate.State.MARKET_INTERRUPTED;
      auditRecorder.record(command, accepted, admissionGate.state(), status, now);
      return new GatewayOperationResult(
          GatewayOperation.INTERRUPT_MARKET,
          accepted,
          admissionGate.state(),
          accepted ? "MARKET_INTERRUPTED" : admissionGate.state().name(),
          status,
          now);
    }
  }

  /** Closes admission and starts the idempotent Risk-owned trading-session close workflow. */
  public GatewayOperationResult closeDay(String actor, String reason) {
    synchronized (stateLock) {
      final GatewayOperationalCommand command =
          new GatewayOperationalCommand(GatewayOperation.CLOSE_DAY, actor, reason);
      final Instant now = clock.instant();
      final TradingSystemStatus status = operationalState.current(statusEvaluator, now);
      automation.closeDay(status, now);
      auditRecorder.record(command, true, admissionGate.state(), status, now);
      return new GatewayOperationResult(
          GatewayOperation.CLOSE_DAY, true, admissionGate.state(), "MARKET_CLOSED", status, now);
    }
  }

  private TradingSystemStatus currentStatus(Instant now) {
    return operationalState.current(
        statusEvaluator, now, admissionGate.state() == GatewayAdmissionGate.State.OPEN);
  }

  /** Capture the decision under the authority lock; diagnostic sinks run outside it. */
  private <T> T withProtectionLog(Function<ProtectionCapture, T> operation) {
    ProtectionCapture capture = null;
    try {
      synchronized (stateLock) {
        capture = new ProtectionCapture(clock.instant(), admissionGate.state());
        return operation.apply(capture);
      }
    } finally {
      if (capture != null) {
        capture.emit();
      }
    }
  }

  private final class ProtectionCapture {
    private final Instant now;
    private final GatewayAdmissionGate.State before;
    private boolean previousPreserved;
    private GatewayProtectionEvidence previous;
    private ProtectionTransition transition;

    private ProtectionCapture(Instant now, GatewayAdmissionGate.State before) {
      this.now = now;
      this.before = before;
    }

    private void preservePrevious() {
      previousPreserved = true;
      try {
        if (LOGGER.isWarnEnabled() && before != GatewayAdmissionGate.State.CLOSED
            && before != GatewayAdmissionGate.State.MARKET_INTERRUPTED) {
          previous = operationalState.protectionEvidence(now);
        }
      } catch (RuntimeException diagnosticFailure) {
        // A diagnostic capture failure must not prevent a protective action.
      }
    }

    private void capture(TradingSystemStatus status, TradingSystemObservation reported) {
      try {
        final var after = admissionGate.state();
        if (before != after && (after == GatewayAdmissionGate.State.NEW_ORDERS_PAUSED
            || after == GatewayAdmissionGate.State.MARKET_INTERRUPTED) && LOGGER.isWarnEnabled()) {
          // A late report may have caught up after an expired prior decision. Preserve both.
          final var prior = previousPreserved ? previous : operationalState.protectionEvidence(now);
          transition = new ProtectionTransition(before, after, status, prior,
              reported == null ? null : operationalState.protectionEvidence(now, reported));
        }
      } catch (RuntimeException diagnosticFailure) {
        // The Gate and durable audit do not depend on diagnostic capture.
      }
    }

    private void emit() {
      if (transition == null) {
        return;
      }
      try {
        if (LOGGER.isWarnEnabled()) {
          LOGGER.warn("Gateway automatic protection evidence: from={} to={} evaluatedAt={} "
                  + "reasonCount={} reasons={} previous={} reported={}",
              transition.before(), transition.after(), transition.status().evaluatedAt(),
              transition.status().reasons().size(),
              transition.status().reasons().stream().limit(MAX_LOGGED_PROTECTION_REASONS).toList(),
              transition.previous() == null ? "UNVERIFIED" : transition.previous(),
              transition.reported() == null ? "NO_NEW_REPORT" : transition.reported());
        }
      } catch (RuntimeException diagnosticFailure) {
        // A failed diagnostic sink does not change the completed decision or its audit.
      }
    }
  }

  private record ProtectionTransition(GatewayAdmissionGate.State before,
      GatewayAdmissionGate.State after, TradingSystemStatus status,
      GatewayProtectionEvidence previous, GatewayProtectionEvidence reported) {}
}
