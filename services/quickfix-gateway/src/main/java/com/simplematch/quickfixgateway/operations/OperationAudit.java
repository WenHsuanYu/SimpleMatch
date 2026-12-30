package com.simplematch.quickfixgateway.operations;

import com.simplematch.quickfixgateway.fix.AdmissionGate;
import java.time.Instant;
import java.util.UUID;

/** Immutable audit fact for an operator or automatic Gateway admission command. */
public record OperationAudit(
    UUID auditId,
    OperationalCommand command,
    Decision decision,
    Instant recordedAt) {
  /** Validates one audit record before its Gateway-owned store accepts it. */
  public OperationAudit {
    auditId = OperationalStatusValidation.required(auditId, "auditId");
    command = OperationalStatusValidation.required(command, "command");
    decision = OperationalStatusValidation.required(decision, "decision");
    recordedAt = OperationalStatusValidation.required(recordedAt, "recordedAt");
  }

  /** Outcome, resulting gate state, and evaluated readiness recorded for one command. */
  public record Decision(
      OperationOutcome outcome,
      AdmissionGate.State gateState,
      TradingReadiness readiness) {
    /** Validates the immutable audit decision facts. */
    public Decision {
      outcome = OperationalStatusValidation.required(outcome, "outcome");
      gateState = OperationalStatusValidation.required(gateState, "gateState");
      readiness = OperationalStatusValidation.required(readiness, "readiness");
    }
  }
}
