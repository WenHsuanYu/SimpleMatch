package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class KubernetesMarketDataPressureEvidenceTest {
  @Test
  void rejectsClosedAdmissionEvenWhenEligible() throws Exception {
    final var status =
        new ObjectMapper()
            .readTree(
                """
                {"gateState":"CLOSED","tradingSystemStatus":{"openEligible":true}}
                """);
    assertThrows(
        AssertionError.class, () -> KubernetesMarketDataPressureEvidence.requireOpen(status));
  }
}
