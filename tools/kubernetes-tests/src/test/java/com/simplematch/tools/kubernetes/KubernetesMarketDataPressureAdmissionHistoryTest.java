package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

final class KubernetesMarketDataPressureAdmissionHistoryTest {
  private final ObjectMapper json = new ObjectMapper();

  @Test
  void rejectsAnAuditedTransientCloseAndReopenEvenWhenFinalStateIsOpen() throws Exception {
    final var baseline = json.readTree("[{\"id\":\"original\",\"state\":\"OPEN\"}]");
    final var changed =
        json.readTree(
            """
            [{"id":"original","state":"OPEN"},
             {"id":"pause","state":"NEW_ORDERS_PAUSED"},
             {"id":"reopen","state":"OPEN"}]
            """);
    KubernetesMarketDataPressureAdmissionHistory.requireUnchanged(baseline, baseline);
    assertThrows(AssertionError.class,
        () -> KubernetesMarketDataPressureAdmissionHistory.requireUnchanged(baseline, changed));
  }
}
