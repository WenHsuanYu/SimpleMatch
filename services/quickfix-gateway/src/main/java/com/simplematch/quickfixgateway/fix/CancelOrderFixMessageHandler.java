package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.DurableIntentStore;
import com.simplematch.quickfixgateway.wal.FixCommandIntent;
import com.simplematch.quickfixgateway.wal.WalRecord;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.function.Predicate;
import quickfix.FieldNotFound;
import quickfix.Message;
import quickfix.SessionID;
import quickfix.field.ClOrdID;
import quickfix.field.OrigClOrdID;

/** Owns the durable admission path for a FIX OrderCancelRequest message. */
final class CancelOrderFixMessageHandler {
  private static final FixInboundValidationFailure UNKNOWN_ORDER =
      new FixInboundValidationFailure(
          "UNKNOWN_ORDER", "original order does not belong to FIX session");

  private final DurableIntentStore intentStore;
  private final OrderSessionRegistry orderSessionRegistry;
  private final RiskSubmissionResponder riskSubmissionResponder;
  private final AdmissionGate admissionGate;
  private final Clock clock;
  private final Predicate<Message> staleResendDetector;

  private CancelOrderFixMessageHandler(Builder builder) {
    this.intentStore = builder.intentStore;
    this.orderSessionRegistry = builder.orderSessionRegistry;
    this.riskSubmissionResponder = builder.riskSubmissionResponder;
    this.admissionGate = builder.admissionGate;
    this.clock = builder.clock;
    this.staleResendDetector = builder.staleResendDetector;
  }

  static Builder builder(
      DurableIntentStore intentStore,
      OrderSessionRegistry orderSessionRegistry,
      RiskSubmissionResponder riskSubmissionResponder,
      AdmissionGate admissionGate) {
    return new Builder(intentStore, orderSessionRegistry, riskSubmissionResponder, admissionGate);
  }

  static final class Builder {
    private final DurableIntentStore intentStore;
    private final OrderSessionRegistry orderSessionRegistry;
    private final RiskSubmissionResponder riskSubmissionResponder;
    private final AdmissionGate admissionGate;
    private Clock clock = Clock.systemUTC();
    private Predicate<Message> staleResendDetector = message -> false;

    private Builder(
        DurableIntentStore intentStore,
        OrderSessionRegistry orderSessionRegistry,
        RiskSubmissionResponder riskSubmissionResponder,
        AdmissionGate admissionGate) {
      this.intentStore = Objects.requireNonNull(intentStore, "intentStore");
      this.orderSessionRegistry =
          Objects.requireNonNull(orderSessionRegistry, "orderSessionRegistry");
      this.riskSubmissionResponder =
          Objects.requireNonNull(riskSubmissionResponder, "riskSubmissionResponder");
      this.admissionGate = Objects.requireNonNull(admissionGate, "admissionGate");
    }

    Builder clock(Clock clock) {
      this.clock = Objects.requireNonNull(clock, "clock");
      return this;
    }

    Builder staleResendDetector(Predicate<Message> staleResendDetector) {
      this.staleResendDetector =
          Objects.requireNonNull(staleResendDetector, "staleResendDetector");
      return this;
    }

    CancelOrderFixMessageHandler build() {
      return new CancelOrderFixMessageHandler(this);
    }
  }

  void handle(Message message, SessionID sessionId) throws FieldNotFound {
    final String origClOrdId = FixInboundFieldValues.optionalString(message, OrigClOrdID.FIELD);
    final String cancelClOrdId = FixInboundFieldValues.optionalString(message, ClOrdID.FIELD);
    final FixInboundIdentity identity =
        FixInboundIdentityValidator.validateCancel(sessionId, cancelClOrdId, origClOrdId);
    if (!identity.valid()) {
      riskSubmissionResponder.rejectInbound(
          identity.failure(),
          sessionId,
          new FixCancelOrderReference(rejectionOrderIdFor(origClOrdId), cancelClOrdId, origClOrdId));
      return;
    }
    if (staleResendDetector.test(message)) {
      riskSubmissionResponder.rejectInbound(
          DailyFixSessionBoundary.STALE_PRIOR_SESSION_RESEND,
          sessionId,
          new FixCancelOrderReference(rejectionOrderIdFor(origClOrdId), cancelClOrdId, origClOrdId));
      return;
    }
    final var original = intentStore.findOriginal(sessionId, origClOrdId)
        .filter(DurableIntentStore.Entry::eligibleForCancel).orElse(null);
    if (original == null) {
      riskSubmissionResponder.rejectInbound(
          admissionGate.allowsCancellations() ? UNKNOWN_ORDER : admissionGate.cancelFailure(),
          sessionId,
          new FixCancelOrderReference(rejectionOrderIdFor(origClOrdId), cancelClOrdId, origClOrdId));
      return;
    }
    final WalRecord originalRecord = original.record();
    final FixCancelOrderReference reference =
        new FixCancelOrderReference(originalRecord.orderId(), cancelClOrdId, origClOrdId);
    final OrderSessionState existing = orderSessionRegistry
        .find(sessionId, original.canonicalOrderId()).orElse(null);
    if (existing == null) {
      riskSubmissionResponder.rejectInbound(UNKNOWN_ORDER, sessionId, reference);
      return;
    }
    final FixCommandIntent intent;
    try {
      intent = FixInboundCommandFactory.cancelOrder(message, identity, originalRecord);
    } catch (FieldNotFound | IllegalArgumentException failure) {
      riskSubmissionResponder.rejectInbound(
          FixInboundValidationFailure.fromException("INVALID_CANCEL", failure),
          sessionId,
          reference,
          existing.currentOrdStatus());
      return;
    }
    final var permission = admissionGate.snapshot();
    final var resolved = intentStore.claimWhenPermitted(intent, Instant.now(clock),
        () -> (permission.state() == AdmissionGate.State.OPEN
            || permission.state() == AdmissionGate.State.NEW_ORDERS_PAUSED)
            && admissionGate.snapshot().equals(permission));
    if (resolved.isEmpty()) {
      riskSubmissionResponder.rejectInbound(
          admissionGate.cancelFailure(), sessionId, reference, existing.currentOrdStatus());
      return;
    }
    final var claim = resolved.orElseThrow();
    switch (claim.type()) {
      case FIRST -> {
        if (!admissionGate.snapshot().equals(permission)) {
          throw new IllegalStateException("Admission permission changed after durable claim");
        }
        riskSubmissionResponder.submitCancelOrder(
            sessionId,
            claim.entry().record(),
            claim.entry().canonicalOrderId(),
            existing.currentOrdStatus());
      }
      case REPEAT -> riskSubmissionResponder.repeatCancelOrder(
          sessionId, claim.entry(), existing.currentOrdStatus());
      case CONFLICT -> riskSubmissionResponder.rejectInbound(
          new FixInboundValidationFailure(
              "DUPLICATE_CL_ORD_ID_CONFLICT", "cl_ord_id already identifies a different order"),
          sessionId, reference, existing.currentOrdStatus());
      default -> throw new IllegalStateException("Unknown intent claim");
    }
  }

  private String rejectionOrderIdFor(String origClOrdId) {
    return origClOrdId.isBlank() ? "" : FixInboundCommandFactory.orderIdFor(origClOrdId);
  }
}
