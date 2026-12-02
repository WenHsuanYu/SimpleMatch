package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;

/** Validates observations of the critical business path during Market Data pressure. */
final class KubernetesMarketDataPressureEvidence {
  private KubernetesMarketDataPressureEvidence() {}

  static void requireOpen(JsonNode status) {
    assertTrue(
        "OPEN".equals(status.path("gateState").asText())
            && status.path("tradingSystemStatus").path("openEligible").isBoolean()
            && status.path("tradingSystemStatus").path("openEligible").booleanValue(),
        "Critical admission must remain OPEN and eligible");
  }
}
