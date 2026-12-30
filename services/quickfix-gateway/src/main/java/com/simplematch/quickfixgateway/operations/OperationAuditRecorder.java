package com.simplematch.quickfixgateway.operations;

import java.time.Instant;
import java.util.UUID;

/** Writes Gateway operation audit facts without exposing persistence to admission policy. */
final class OperationAuditRecorder {
  private static final String SYSTEM_ACTOR = "system";
  private final OperationAuditStore auditStore;

  OperationAuditRecorder(OperationAuditStore auditStore) {
    this.auditStore = auditStore;
  }

  void record(
      OperationalCommand command, OperationAudit.Decision decision, Instant occurredAt) {
    auditStore.append(new OperationAudit(UUID.randomUUID(), command, decision, occurredAt));
  }

  void recordAutomatic(GatewayAdmissionAutomation.AutomaticAudit audit) {
    record(
        new OperationalCommand(audit.operation(), SYSTEM_ACTOR, audit.reason()),
        new OperationAudit.Decision(
            OperationOutcome.ACCEPTED, audit.gateState(), audit.status().readiness()),
        audit.occurredAt());
  }
}
