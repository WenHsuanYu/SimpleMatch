package com.simplematch.quickfixgateway.operations;

import com.simplematch.quickfixgateway.fix.AdmissionGate;

/** Derives the stable reason returned when an explicit market-open command is refused. */
final class GatewayOpenRejections {
  private GatewayOpenRejections() {}

  static String reason(
      AdmissionGate.State gateState,
      TradingSystemStatus status,
      int readyChecks,
      int requiredReadyChecks) {
    if (gateState == AdmissionGate.State.CLOSED) {
      return "TRADING_DAY_CLOSED";
    }
    if (gateState == AdmissionGate.State.OPEN) {
      return "ALREADY_OPEN";
    }
    if (!status.isOpenEligible()) {
      return status.reasons().isEmpty() ? status.readiness().name() : status.reasons().getFirst();
    }
    return "READY_CHECKS_" + readyChecks + "_OF_" + requiredReadyChecks;
  }
}
