package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Offline regression checks for observer transport evidence and finite wall-clock budgets. */
class KubernetesMatchingObserverTransportTest {
  private final ObjectMapper json = new ObjectMapper();
  @TempDir Path evidence;

  @Test
  void commandObservationMustNotOverwriteTheOriginalMatchingEventEvidence() throws Exception {
    final String phase = "critical-consumer-recovery";
    final var event =
        json.readTree(
            """
            {"eventId":"event-1","sourceCommandId":"command-1"}
            """);
    final var command =
        json.readTree(
            """
            {"commandId":"command-1","physicalDeliveryCount":1}
            """);
    final var failed =
        json.readTree(
            """
            {"status":"FAIL","commandId":"command-1","reason":"source missing"}
            """);

    KubernetesMatchingObserverTransport.writeHostEvidence(
        evidence, phase, "matching-event-observation.json", json.writeValueAsString(event));
    KubernetesMatchingObserverTransport.writeHostEvidence(
        evidence, phase, "matching-command-observation.json", json.writeValueAsString(command));
    KubernetesMatchingObserverTransport.writeHostEvidence(
        evidence, phase, "matching-event-observer-verdict.json",
        json.writeValueAsString(failed));

    assertEquals(event, json.readTree(Files.readString(
        evidence.resolve("matching-critical-consumer-recovery.json"))));
    assertEquals(command, json.readTree(Files.readString(
        evidence.resolve("matching-critical-consumer-recovery-command-observation.json"))));
    assertEquals(failed, json.readTree(Files.readString(
        evidence.resolve("matching-critical-consumer-recovery-observer-verdict.json"))));
  }

  @Test
  void podAvailabilityCheckConsumesTheOriginalTransportWallClockBudget() throws Exception {
    final var budget = OperationBudget.start(Duration.ofMillis(200));
    final var checked = new AtomicBoolean();

    assertThrows(TimeoutException.class, () ->
        KubernetesMatchingObserverTransport.requireAvailableWithinBudget(
            budget, Duration.ofSeconds(5), remainingLifetime -> {
              checked.set(true);
              assertTrue(remainingLifetime.compareTo(Duration.ofSeconds(5)) > 0);
              Thread.sleep(350);
            }));
    assertTrue(checked.get(), "the availability check must consume the original budget");
  }
}
