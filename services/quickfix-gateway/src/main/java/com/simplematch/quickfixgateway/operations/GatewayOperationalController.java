package com.simplematch.quickfixgateway.operations;

import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;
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
  private final AdmissionGate admissionGate;
  private final TradingSystemStatusEvaluator statusEvaluator;
  private final OperationalState operationalState;
  private final GatewayAdmissionAutomation automation;
  private final OperationAuditRecorder auditRecorder;
  private final Clock clock;
  private final Duration riskIdentityMaxAge;
  private final DurableIntentReplayService recovery;
  private final AtomicBoolean opening = new AtomicBoolean();

  /** Creates the single-process Gateway operational authority. */
  public GatewayOperationalController(
      GatewayAdmissionAutomation automation,
      TradingSystemStatusEvaluator statusEvaluator,
      OperationAuditStore auditStore,
      DurableIntentReplayService recovery) {
    this.automation = Objects.requireNonNull(automation, "automation");
    this.admissionGate = automation.admissionGate();
    this.statusEvaluator = Objects.requireNonNull(statusEvaluator, "statusEvaluator");
    final OperationalPolicy policy = automation.policy();
    this.operationalState = new OperationalState(
        statusEvaluator.expectedPartitionCount(), policy.admission().staleStatusAfter(),
        policy.localBacklogProtection() ? Optional.of(GatewayBacklogPolicy.local())
            : Optional.empty());
    this.auditRecorder = new OperationAuditRecorder(auditStore);
    this.clock = automation.clock();
    this.riskIdentityMaxAge = policy.admission().staleStatusAfter();
    this.recovery = Objects.requireNonNull(recovery);
  }

  /** Creates the Local controller with bounded progress-aware admission. */
  public static GatewayOperationalController local(
      GatewayAdmissionAutomation automation,
      TradingSystemStatusEvaluator statusEvaluator,
      OperationAuditStore auditStore,
      DurableIntentReplayService recovery) {
    return new GatewayOperationalController(
        automation.withLocalBacklogProtection(), statusEvaluator, auditStore, recovery);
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
    final var captured = captureWithLock(protection -> {
      final Instant now = protection.now;
      protection.preservePrevious();
      final TradingSystemStatus status = operationalState.report(
          observation, statusEvaluator, now,
          protection.before == AdmissionGate.State.OPEN);
      final GatewayAdmissionAutomation.PendingSideEffects effects;
      try {
        effects = automation.apply(status, now);
      } finally {
        protection.capture(status, observation);
      }
      return new Decision<>(status, effects);
    });
    try {
      runOutsideLock(captured.result().effects());
      return captured.result().value();
    } finally {
      captured.capture().emit();
    }
  }

  /** Fails closed immediately when the required complete live collection is unavailable. */
  public TradingSystemStatus reportCollectionFailure() {
    return reportCollectionFailure("LIVE_COLLECTION_UNAVAILABLE");
  }

  /** Fails closed immediately with a classified internal reason code recorded in audit. */
  public TradingSystemStatus reportCollectionFailure(String reasonCode) {
    final String auditReason =
        reasonCode == null || reasonCode.isBlank() ? "LIVE_COLLECTION_UNAVAILABLE" : reasonCode;
    final var captured = captureWithLock(protection -> {
      final Instant now = protection.now;
      protection.preservePrevious();
      operationalState.invalidateCollection();
      final TradingSystemStatus status = operationalState.current(statusEvaluator, now);
      final GatewayAdmissionAutomation.PendingSideEffects effects;
      try {
        if (admissionGate.state() == AdmissionGate.State.CLOSED) {
          effects = GatewayAdmissionAutomation.PendingSideEffects.NONE;
        } else {
          final boolean changed = admissionGate.state()
              != AdmissionGate.State.MARKET_INTERRUPTED;
          admissionGate.interruptMarket();
          effects = changed
              ? new GatewayAdmissionAutomation.PendingSideEffects(
                  new GatewayAdmissionAutomation.AutomaticAudit(
                      GatewayOperation.INTERRUPT_MARKET,
                      auditReason,
                      admissionGate.state(),
                      status,
                      now),
                  null)
              : GatewayAdmissionAutomation.PendingSideEffects.NONE;
        }
      } finally {
        protection.capture(status, null);
      }
      return new Decision<>(status, effects);
    });
    try {
      runOutsideLock(captured.result().effects());
      return captured.result().value();
    } finally {
      captured.capture().emit();
    }
  }

  /** Interrupts on confirmed durable quarantine even when other observations have failed. */
  public void interruptForDurableQuarantine(CriticalConsumer component) {
    final var captured = captureWithLock(protection -> {
      Objects.requireNonNull(component, "component");
      final Instant now = protection.now;
      protection.preservePrevious();
      operationalState.markDurableQuarantine(component, now);
      final AdmissionGate.State previous = protection.before;
      if (previous == AdmissionGate.State.CLOSED) {
        return GatewayAdmissionAutomation.PendingSideEffects.NONE;
      }
      admissionGate.interruptMarket();
      if (previous != AdmissionGate.State.MARKET_INTERRUPTED) {
        final TradingSystemStatus status = operationalState.current(statusEvaluator, now);
        try {
          return new GatewayAdmissionAutomation.PendingSideEffects(
              new GatewayAdmissionAutomation.AutomaticAudit(
                  GatewayOperation.INTERRUPT_MARKET,
                  status.reasons().getFirst(),
                  admissionGate.state(),
                  status,
                  now),
              null);
        } finally {
          protection.capture(status, null);
        }
      }
      return GatewayAdmissionAutomation.PendingSideEffects.NONE;
    });
    try {
      runOutsideLock(captured.result());
    } finally {
      captured.capture().emit();
    }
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
   * Reassesses the latest observation for staleness and retries any pending explicit close request.
   *
   * @return the current domain readiness decision after automatic protection is applied
   */
  public TradingSystemStatus monitor() {
    final var decision = withProtectionLog(protection -> {
      final Instant now = protection.now;
      final TradingSystemStatus status = currentStatus(now);
      final GatewayAdmissionAutomation.PendingSideEffects effects;
      try {
        effects = automation.monitor(status, now);
      } finally {
        protection.capture(status, null);
      }
      return new Decision<>(status, effects);
    });
    runOutsideLock(decision.effects());
    return decision.value();
  }

  /** Returns the current readiness status without creating side effects or an audit record. */
  public OperationResult status() {
    synchronized (stateLock) {
      final Instant now = clock.instant();
      final TradingSystemStatus status = currentStatus(now);
      return new OperationResult(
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
  public OperationResult open(String actor, String reason) {
    final var command = new OperationalCommand(GatewayOperation.OPEN, actor, reason);
    if (!opening.compareAndSet(false, true)) {
      return publishOpen(command, null);
    }
    try {
      final var decision = withProtectionLog(protection -> {
        final var assessment = assessOpen(protection);
        final var snapshot = admissionGate.snapshot();
        if (!eligible(snapshot, assessment.status())) {
          return new Decision<AdmissionGate.GateState>(null, assessment.effects());
        }
        // Cancel admission remains permitted during an ordinary pause, but not while
        // reconciling a closed snapshot for a requested transition back to OPEN.
        if (snapshot.state() == AdmissionGate.State.NEW_ORDERS_PAUSED) {
          admissionGate.interruptMarket();
        }
        return new Decision<>(admissionGate.snapshot(), assessment.effects());
      });
      runOutsideLock(decision.effects());
      final var expected = decision.value();
      // Reconciliation may call Risk. Neither an authority lock nor a transaction spans it.
      final List<DurableIntentStore.Entry> candidates =
          expected == null ? List.of() : recovery.prepareOpen();
      final var result = publishOpen(command, expected);
      if (result.accepted()) {
        recovery.resumeAfterOpen(candidates, admissionGate);
      }
      return result;
    } catch (RuntimeException failure) {
      synchronized (stateLock) {
        operationalState.invalidateCollection();
        admissionGate.interruptMarket();
      }
      throw failure;
    } finally {
      opening.set(false);
    }
  }

  private OpenAssessment assessOpen(ProtectionCapture protection) {
    final var current = currentStatus(protection.now);
    final GatewayAdmissionAutomation.PendingSideEffects effects;
    try {
      effects = automation.apply(current, protection.now);
    } finally {
      protection.capture(current, null);
    }
    return new OpenAssessment(operationalState.current(statusEvaluator, protection.now), effects);
  }

  private boolean eligible(AdmissionGate.GateState expected, TradingSystemStatus status) {
    return expected != null && admissionGate.canOpen(expected)
        && status.isOpenEligible()
        && operationalState.consecutiveOpenEligibleChecks()
            >= automation.requiredConsecutiveOpenEligibleChecks();
  }

  private OperationResult publishOpen(
      OperationalCommand command, AdmissionGate.GateState expected) {
    final var preCheck = withProtectionLog(protection -> {
      final var assessment = assessOpen(protection);
      if (!eligible(expected, assessment.status())) {
        return new OpenStep(
            prepareRejection(assessment.status(), protection.now),
            false,
            admissionGate.state(),
            assessment.status(),
            protection.now,
            assessment.effects());
      }
      return new OpenStep(
          null, true, expected.state(), assessment.status(), protection.now, assessment.effects());
    });
    runOutsideLock(preCheck.effects());
    if (preCheck.rejection() != null) {
      auditRecorder.record(
          command,
          new OperationAudit.Decision(
              OperationOutcome.REJECTED, preCheck.gateState(), preCheck.status().readiness()),
          preCheck.now());
      return preCheck.rejection();
    }
    // This durable approval records the closed epoch, never a completed OPEN.
    auditRecorder.record(
        command,
        new OperationAudit.Decision(
            OperationOutcome.ACCEPTED, preCheck.gateState(), preCheck.status().readiness()),
        preCheck.now());

    final var publication = withProtectionLog(protection -> {
      // A synchronous database write can outlive readiness freshness.
      // Reassess with a fresh clock and compare the reconciled epoch before publication.
      final var assessment = assessOpen(protection);
      if (eligible(expected, assessment.status()) && admissionGate.open(expected)) {
        operationalState.pinOpenedSource();
        return new OpenStep(
            null,
            true,
            AdmissionGate.State.OPEN,
            assessment.status(),
            protection.now,
            assessment.effects());
      }
      return new OpenStep(
          prepareRejection(assessment.status(), protection.now),
          false,
          admissionGate.state(),
          assessment.status(),
          protection.now,
          assessment.effects());
    });
    runOutsideLock(publication.effects());
    if (publication.rejection() != null) {
      auditRecorder.record(
          command,
          new OperationAudit.Decision(
              OperationOutcome.REJECTED, publication.gateState(), publication.status().readiness()),
          publication.now());
      return publication.rejection();
    }
    // Record the transition only after its actual publication. Failure interrupts
    // admission through the caller's catch and prevents recovery resubmission.
    auditRecorder.record(
        command,
        new OperationAudit.Decision(
            OperationOutcome.ACCEPTED,
            AdmissionGate.State.OPEN,
            publication.status().readiness()),
        publication.now());
    return new OperationResult(
        GatewayOperation.OPEN,
        true,
        publication.gateState(),
        "OPENED",
        publication.status(),
        publication.now());
  }

  private OperationResult prepareRejection(TradingSystemStatus status, Instant now) {
    final var state = admissionGate.state();
    final String rejection = GatewayOpenRejections.reason(
        state, status, operationalState.consecutiveOpenEligibleChecks(),
        automation.requiredConsecutiveOpenEligibleChecks());
    return new OperationResult(
        GatewayOperation.OPEN, false, state, rejection, status, now);
  }

  /** Pauses only new orders while retaining cancellation admission in an active session. */
  public OperationResult pauseNewOrders(String actor, String reason) {
    final OperationalCommand command =
        new OperationalCommand(GatewayOperation.PAUSE_NEW_ORDERS, actor, reason);
    final OperationResult result = withStateLock(() -> {
      final Instant now = clock.instant();
      final TradingSystemStatus status = currentStatus(now);
      if (admissionGate.state() != AdmissionGate.State.CLOSED) {
        admissionGate.pauseNewOrders(command.reason());
      }
      final AdmissionGate.State state = admissionGate.state();
      final boolean accepted = state == AdmissionGate.State.NEW_ORDERS_PAUSED;
      return new OperationResult(
          GatewayOperation.PAUSE_NEW_ORDERS,
          accepted,
          state,
          accepted ? "NEW_ORDERS_PAUSED" : state.name(),
          status,
          now);
    });
    auditRecorder.record(
        command,
        new OperationAudit.Decision(
            result.accepted() ? OperationOutcome.ACCEPTED : OperationOutcome.REJECTED,
            result.gateState(),
            result.tradingSystemStatus().readiness()),
        result.occurredAt());
    return result;
  }

  /**
   * Interrupts new-order and cancellation admission because an operator has found an integrity
   * risk.
   */
  public OperationResult interruptMarket(String actor, String reason) {
    final OperationalCommand command =
        new OperationalCommand(GatewayOperation.INTERRUPT_MARKET, actor, reason);
    final OperationResult result = withStateLock(() -> {
      final Instant now = clock.instant();
      final TradingSystemStatus status = currentStatus(now);
      if (admissionGate.state() != AdmissionGate.State.CLOSED) {
        admissionGate.interruptMarket();
      }
      final AdmissionGate.State state = admissionGate.state();
      final boolean accepted = state == AdmissionGate.State.MARKET_INTERRUPTED;
      return new OperationResult(
          GatewayOperation.INTERRUPT_MARKET,
          accepted,
          state,
          accepted ? "MARKET_INTERRUPTED" : state.name(),
          status,
          now);
    });
    auditRecorder.record(
        command,
        new OperationAudit.Decision(
            result.accepted() ? OperationOutcome.ACCEPTED : OperationOutcome.REJECTED,
            result.gateState(),
            result.tradingSystemStatus().readiness()),
        result.occurredAt());
    return result;
  }

  /** Closes admission and starts the idempotent Risk-owned trading-session close workflow. */
  public OperationResult closeDay(String actor, String reason) {
    final OperationalCommand command =
        new OperationalCommand(GatewayOperation.CLOSE_DAY, actor, reason);
    final var decision = withStateLock(() -> {
      final Instant now = clock.instant();
      final TradingSystemStatus status = currentStatus(now);
      final GatewayAdmissionAutomation.PendingSideEffects close =
          automation.closeDay(status, now);
      final AdmissionGate.State state = admissionGate.state();
      return new Decision<>(
          new OperationResult(
              GatewayOperation.CLOSE_DAY, true, state, "MARKET_CLOSED", status, now),
          close);
    });
    runOutsideLock(decision.effects());
    final OperationResult result = decision.value();
    auditRecorder.record(
        command,
        new OperationAudit.Decision(
            OperationOutcome.ACCEPTED,
            result.gateState(),
            result.tradingSystemStatus().readiness()),
        result.occurredAt());
    return result;
  }

  private <T> T withStateLock(Supplier<T> action) {
    synchronized (stateLock) {
      return action.get();
    }
  }

  private void runOutsideLock(GatewayAdmissionAutomation.PendingSideEffects effects) {
    if (effects == null) {
      return;
    }
    final var audit = effects.automaticAudit();
    if (audit != null) {
      auditRecorder.recordAutomatic(audit);
    }
    final var attempt = effects.closeAttempt();
    if (attempt != null) {
      final RuntimeException failure = executeCloseAttempt(attempt);
      synchronized (stateLock) {
        automation.finishCloseAttempt(attempt, failure);
      }
    }
  }

  private RuntimeException executeCloseAttempt(
      TradingSessionCloseCoordinator.CloseAttempt attempt) {
    final List<DurableIntentStore.Entry> unresolved;
    try {
      unresolved = recovery.reconcileBeforeClose();
    } catch (RuntimeException failure) {
      return failure;
    }
    if (!unresolved.isEmpty()) {
      return new RetryableTradingSessionCloseException(
          "Unresolved durable FIX intents remain before closing trading session: "
              + unresolved.size(),
          null);
    }
    return automation.executeRemoteClose(attempt);
  }

  private record Decision<T>(T value, GatewayAdmissionAutomation.PendingSideEffects effects) {}

  private record OpenAssessment(
      TradingSystemStatus status, GatewayAdmissionAutomation.PendingSideEffects effects) {}

  private record OpenStep(
      OperationResult rejection,
      boolean eligible,
      AdmissionGate.State gateState,
      TradingSystemStatus status,
      Instant now,
      GatewayAdmissionAutomation.PendingSideEffects effects) {}

  private TradingSystemStatus currentStatus(Instant now) {
    return operationalState.current(
        statusEvaluator, now, admissionGate.state() == AdmissionGate.State.OPEN);
  }

  /** Capture the decision under the authority lock; diagnostic sinks run outside it. */
  private <T> Captured<T> captureWithLock(Function<ProtectionCapture, T> operation) {
    synchronized (stateLock) {
      final ProtectionCapture capture = new ProtectionCapture(clock.instant(), admissionGate.state());
      return new Captured<>(operation.apply(capture), capture);
    }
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

  private record Captured<T>(T result, ProtectionCapture capture) {}

  private final class ProtectionCapture {
    private final Instant now;
    private final AdmissionGate.State before;
    private boolean previousPreserved;
    private GatewayProtectionEvidence previous;
    private ProtectionTransition transition;

    private ProtectionCapture(Instant now, AdmissionGate.State before) {
      this.now = now;
      this.before = before;
    }

    private void preservePrevious() {
      previousPreserved = true;
      try {
        if (LOGGER.isWarnEnabled() && before != AdmissionGate.State.CLOSED
            && before != AdmissionGate.State.MARKET_INTERRUPTED) {
          previous = operationalState.protectionEvidence(now);
        }
      } catch (RuntimeException diagnosticFailure) {
        // A diagnostic capture failure must not prevent a protective action.
      }
    }

    private void capture(TradingSystemStatus status, TradingSystemObservation reported) {
      try {
        final var after = admissionGate.state();
        if (before != after && (after == AdmissionGate.State.NEW_ORDERS_PAUSED
            || after == AdmissionGate.State.MARKET_INTERRUPTED) && LOGGER.isWarnEnabled()) {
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

  private record ProtectionTransition(AdmissionGate.State before,
      AdmissionGate.State after, TradingSystemStatus status,
      GatewayProtectionEvidence previous, GatewayProtectionEvidence reported) {}
}
