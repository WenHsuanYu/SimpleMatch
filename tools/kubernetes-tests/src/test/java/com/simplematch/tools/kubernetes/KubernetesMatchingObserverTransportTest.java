package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.http.HttpHeaders;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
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
    KubernetesMatchingObserverTransport.writeHostEvidence(
        evidence, phase, "matching-event-observation.json", json.writeValueAsString(event));
    KubernetesMatchingObserverTransport.writeHostEvidence(
        evidence, phase, "matching-command-observation.json", json.writeValueAsString(command));

    assertEquals(event, json.readTree(Files.readString(
        evidence.resolve("matching-critical-consumer-recovery.json"))));
    assertEquals(command, json.readTree(Files.readString(
        evidence.resolve("matching-critical-consumer-recovery-command-observation.json"))));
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

  @Test
  void onlyMarkedCommittedPositionUnavailabilityCanBeRetried() throws Exception {
    final var marked = HttpHeaders.of(Map.of("Retry-After", List.of("0")), (a, b) -> true);
    final var unmarked = HttpHeaders.of(Map.of(), (a, b) -> true);
    final var ambiguous = HttpHeaders.of(Map.of("Retry-After", List.of("0", "1")),
        (a, b) -> true);
    final String operation = "matching-committed-positions";
    KubernetesMatchingObserverTransport.requireSuccess(operation, 200, marked);
    assertThrowsExactly(KubernetesMatchingObserverTransport.StablePositionsUnavailable.class,
        () -> KubernetesMatchingObserverTransport.requireSuccess(operation, 503, marked));
    assertThrowsExactly(IOException.class,
        () -> KubernetesMatchingObserverTransport.requireSuccess(operation, 503, unmarked));
    assertThrowsExactly(IOException.class,
        () -> KubernetesMatchingObserverTransport.requireSuccess(operation, 503, ambiguous));
    assertThrowsExactly(IOException.class,
        () -> KubernetesMatchingObserverTransport.requireSuccess("close-barriers", 503, marked));
    assertThrowsExactly(IOException.class,
        () -> KubernetesMatchingObserverTransport.requireSuccess(operation, 500, marked));
  }

  @Test
  void laterCommittedPositionAttemptCannotCollideWithRetainedFailureLog() throws Exception {
    final String operation = "matching-committed-positions";
    final var first = evidence.resolve(KubernetesMatchingObserverTransport.forwardLogName(
        operation));
    Files.createFile(first);
    final var next = evidence.resolve(KubernetesMatchingObserverTransport.forwardLogName(
        operation));
    Files.createFile(next);
    assertNotEquals(first, next);
    assertTrue(Files.isRegularFile(first));
    assertTrue(Files.isRegularFile(next));
    assertEquals("kafka-close-barriers-forward.log",
        KubernetesMatchingObserverTransport.forwardLogName("close-barriers"));
  }
}
