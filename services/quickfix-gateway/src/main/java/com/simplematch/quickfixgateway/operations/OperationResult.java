package com.simplematch.quickfixgateway.operations;

import com.simplematch.quickfixgateway.fix.AdmissionGate;
import java.time.Instant;

/** Result returned by the Gateway application boundary for one operational command. */
public record OperationResult(
    GatewayOperation operation,
    boolean accepted,
    AdmissionGate.State gateState,
    String reason,
    TradingSystemStatus tradingSystemStatus,
    Instant occurredAt) {
  /** Validates the immutable operator-facing result. */
  public OperationResult {
    operation = OperationalStatusValidation.required(operation, "operation");
    gateState = OperationalStatusValidation.required(gateState, "gateState");
    reason = OperationalStatusValidation.requiredText(reason, "reason");
    tradingSystemStatus =
        OperationalStatusValidation.required(tradingSystemStatus, "tradingSystemStatus");
    occurredAt = OperationalStatusValidation.required(occurredAt, "occurredAt");
  }
}
