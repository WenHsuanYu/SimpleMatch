package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.WalCommand;
import com.simplematch.quickfixgateway.wal.WalRecoveryState;
import java.util.Optional;
import quickfix.SessionID;

/** Persists validated new orders before submitting them synchronously to Risk. */
final class NewOrderDurableAdmission {
  private final DurableIntentStore intentStore;
  private final RiskSubmissionResponder riskSubmissionResponder;
  private final AcceptedNewOrderResponder acceptedResponder;
  private final OrderSessionRegistry sessions;

  NewOrderDurableAdmission(
      DurableIntentStore intentStore,
      RiskSubmissionResponder riskSubmissionResponder,
      AcceptedNewOrderResponder acceptedResponder,
      OrderSessionRegistry sessions) {
    this.intentStore = intentStore;
    this.riskSubmissionResponder = riskSubmissionResponder;
    this.acceptedResponder = acceptedResponder;
    this.sessions = sessions;
  }

  Optional<DurableIntentStore.ClaimType> admit(
      PreparedNewOrder preparedOrder, SessionID sessionId, AdmissionGate gate) {
    final var permission = gate.snapshot();
    final var resolved = intentStore.claimWhenPermitted(
        preparedOrder.intent(), preparedOrder.preparedAt(),
        () -> permission.state() == AdmissionGate.State.OPEN
            && gate.snapshot().equals(permission));
    if (resolved.isEmpty()) {
      return Optional.empty();
    }
    final var claim = resolved.orElseThrow();
    switch (claim.type()) {
      case FIRST -> {
        if (!gate.snapshot().equals(permission)) {
          // A committed intent remains UNKNOWN for authoritative recovery.
          throw new IllegalStateException("Admission permission changed after durable claim");
        }
        final var record = claim.entry().record();
        sessions.beginInitialResponse(claim.entry().canonicalOrderId(), sessionId, record);
        if (riskSubmissionResponder.submitNewOrder(
            sessionId, record,
            () -> sessions.removeRejectedOrder(claim.entry().canonicalOrderId(), sessionId))
            .accepted()) {
          acceptedResponder.respond(claim.entry(), sessionId);
        }
        // A failed initial send leaves final delivery blocked for this process.
        sessions.completeInitialResponse(claim.entry().canonicalOrderId());
      }
      case REPEAT -> {
        if (claim.entry().state() == WalRecoveryState.REJECTED
            && claim.entry().record().command() instanceof WalCommand.NewOrder) {
          sessions.removeRejectedOrder(claim.entry().canonicalOrderId(), sessionId);
        }
        riskSubmissionResponder.repeatNewOrder(sessionId, claim.entry());
      }
      case CONFLICT -> {
        // The caller renders the conflict.
      }
      default -> throw new IllegalStateException("Unknown intent claim");
    }
    return Optional.of(claim.type());
  }
}
