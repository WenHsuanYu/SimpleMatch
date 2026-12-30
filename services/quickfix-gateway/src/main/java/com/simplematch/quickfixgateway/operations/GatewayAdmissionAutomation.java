package com.simplematch.quickfixgateway.operations;

import com.simplematch.quickfixgateway.fix.AdmissionGate;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Consumer;

/** Applies automatic readiness protections and coordinates explicit trading-session closure. */
public final class GatewayAdmissionAutomation {
  private final AdmissionGate admissionGate;
  private final OperationalPolicy policy;
  private final TradingSessionCloseCoordinator closeCoordinator;
  private final Clock clock;

  /** Creates the admission automation collaborator over the global gate, policy, and clock. */
  public GatewayAdmissionAutomation(
      AdmissionGate admissionGate,
      OperationalPolicy policy,
      TradingSessionClosePort tradingSessionClosePort,
      Clock clock) {
    this(
        Objects.requireNonNull(admissionGate, "admissionGate"),
        Objects.requireNonNull(policy, "policy"),
        new TradingSessionCloseCoordinator(
            Objects.requireNonNull(tradingSessionClosePort, "tradingSessionClosePort")),
        Objects.requireNonNull(clock, "clock"));
  }

  private GatewayAdmissionAutomation(
      AdmissionGate admissionGate,
      OperationalPolicy policy,
      TradingSessionCloseCoordinator closeCoordinator,
      Clock clock) {
    this.admissionGate = admissionGate;
    this.policy = policy;
    this.closeCoordinator = closeCoordinator;
    this.clock = clock;
  }

  /** Attaches a durable close-request callback so interrupted close resumes across restarts. */
  public GatewayAdmissionAutomation withDurableCloseMarker(Consumer<Instant> marker) {
    return new GatewayAdmissionAutomation(
        admissionGate,
        policy,
        closeCoordinator.withDurableCloseMarker(marker),
        clock);
  }

  AdmissionGate admissionGate() {
    return admissionGate;
  }

  OperationalPolicy policy() {
    return policy;
  }

  Clock clock() {
    return clock;
  }

  GatewayAdmissionAutomation withLocalBacklogProtection() {
    return new GatewayAdmissionAutomation(
        admissionGate,
        policy.withLocalBacklogProtection(),
        closeCoordinator,
        clock);
  }

  PendingSideEffects apply(TradingSystemStatus status, Instant now) {
    if (admissionGate.state() == AdmissionGate.State.CLOSED) {
      return PendingSideEffects.NONE;
    }
    return applyReadinessProtection(status, now);
  }

  PendingSideEffects monitor(TradingSystemStatus status, Instant now) {
    if (admissionGate.state() == AdmissionGate.State.CLOSED) {
      return new PendingSideEffects(null, closeCoordinator.claimAttempt(status, now));
    }
    return apply(status, now);
  }

  PendingSideEffects closeDay(TradingSystemStatus status, Instant now) {
    closeCoordinator.recordCloseRequested(now);
    admissionGate.closeDay();
    return new PendingSideEffects(null, closeCoordinator.claimAttempt(status, now));
  }

  RuntimeException executeRemoteClose(TradingSessionCloseCoordinator.CloseAttempt attempt) {
    return closeCoordinator.executeRemote(attempt);
  }

  void finishCloseAttempt(
      TradingSessionCloseCoordinator.CloseAttempt attempt, RuntimeException failure) {
    closeCoordinator.finishAttempt(attempt, failure);
  }

  int requiredConsecutiveOpenEligibleChecks() {
    return policy.admission().requiredConsecutiveOpenEligibleChecks();
  }

  private PendingSideEffects applyReadinessProtection(TradingSystemStatus status, Instant now) {
    if (status.readiness() == TradingReadiness.INTERRUPT_REQUIRED
        && admissionGate.state() != AdmissionGate.State.MARKET_INTERRUPTED) {
      admissionGate.interruptMarket();
      return new PendingSideEffects(
          new AutomaticAudit(
              GatewayOperation.INTERRUPT_MARKET,
              primaryReason(status),
              admissionGate.state(),
              status,
              now),
          null);
    }
    if (status.readiness() == TradingReadiness.PAUSE_REQUIRED
        && admissionGate.state() == AdmissionGate.State.OPEN) {
      admissionGate.pauseNewOrders(primaryReason(status));
      return new PendingSideEffects(
          new AutomaticAudit(
              GatewayOperation.PAUSE_NEW_ORDERS,
              primaryReason(status),
              admissionGate.state(),
              status,
              now),
          null);
    }
    return PendingSideEffects.NONE;
  }

  private String primaryReason(TradingSystemStatus status) {
    return status.reasons().isEmpty() ? status.readiness().name() : status.reasons().getFirst();
  }

  record AutomaticAudit(
      GatewayOperation operation,
      String reason,
      AdmissionGate.State gateState,
      TradingSystemStatus status,
      Instant occurredAt) {}

  record PendingSideEffects(
      AutomaticAudit automaticAudit,
      TradingSessionCloseCoordinator.CloseAttempt closeAttempt) {
    static final PendingSideEffects NONE = new PendingSideEffects(null, null);
  }
}
