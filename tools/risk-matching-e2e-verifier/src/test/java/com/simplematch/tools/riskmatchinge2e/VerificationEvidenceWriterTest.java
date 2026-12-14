package com.simplematch.tools.riskmatchinge2e;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.tools.riskmatchinge2e.RiskAdmissionProbe.AdmissionObservation;
import com.simplematch.tools.riskmatchinge2e.RiskAdmissionProbe.AdmissionPath;
import io.grpc.Status;
import org.junit.jupiter.api.Test;

/** Protects the normalized Admission evidence consumed by the native Job caller. */
class VerificationEvidenceWriterTest {
  private static final String COMMAND_ID = "00000000-0000-0000-0000-000000000001";
  private static final String ORDER_ID = "00000000-0000-0000-0000-000000000002";
  private static final String ACCOUNT_ID = "00000000-0000-0000-0000-000000000003";

  @Test
  void writesRecoveredAdmissionAsOneNormalizedTerminalOutcome() throws Exception {
    final ObjectMapper json = new ObjectMapper();
    final VerificationEvidenceWriter writer = new VerificationEvidenceWriter(json);
    writer.writeAdmissionOutcome(
        new AdmissionObservation(
            AdmissionPath.RECOVERED_ACCEPTED,
            COMMAND_ID,
            ORDER_ID,
            ACCOUNT_ID,
            true,
            3,
            47_000L,
            Status.Code.UNAVAILABLE,
            "ACCEPTED"));

    final JsonNode outcome = json.readTree(writer.encode()).at("/rm1Observation/outcome");
    assertEquals("RECOVERED_ACCEPTED", outcome.path("path").asText());
    assertEquals(COMMAND_ID, outcome.path("commandId").asText());
    assertEquals("ACCEPTED", outcome.path("terminalStatus").asText());
    assertEquals(3, outcome.path("reconciliationAttempts").asInt());
    assertEquals("UNAVAILABLE", outcome.path("initialGrpcCode").asText());
  }
}
