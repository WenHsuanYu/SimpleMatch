package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KubernetesCriticalIocTest {
  private final ObjectMapper json = new ObjectMapper();
  @TempDir Path temporary;

  @Test
  void expiredFixWindowCannotPublishCompletionAndCancelsClient() {
    final var clock = new AtomicLong(100L);
    final var window = KubernetesCriticalIoc.CompletionWindow.start(
        clock::get, Duration.ofNanos(50));
    final var finished = new FutureTask<Void>(() -> null);
    clock.set(150L);

    assertThrows(TimeoutException.class, () -> KubernetesCriticalIoc.publishCompletion(
        temporary.resolve("complete"), "execution-1", window, finished));
    Assertions.assertFalse(Files.exists(temporary.resolve("complete")));
    Assertions.assertFalse(Files.exists(temporary.resolve("complete.next")));
    Assertions.assertTrue(finished.isCancelled());
  }

  @Test
  void expirationBetweenStagingAndAtomicMoveLeavesNoCompletionFile() {
    final var reads = new AtomicInteger();
    final var window = KubernetesCriticalIoc.CompletionWindow.start(
        () -> reads.incrementAndGet() >= 3 ? 150L : 100L, Duration.ofNanos(50));
    final var finished = new FutureTask<Void>(() -> null);

    assertThrows(TimeoutException.class, () -> KubernetesCriticalIoc.publishCompletion(
        temporary.resolve("complete"), "execution-2", window, finished));
    Assertions.assertFalse(Files.exists(temporary.resolve("complete")));
    Assertions.assertFalse(Files.exists(temporary.resolve("complete.next")));
    Assertions.assertTrue(finished.isCancelled());
  }

  @Test
  void completeSignalUsesAtomicFileOnlyInsideRemainingBudget() throws Exception {
    final var window = KubernetesCriticalIoc.CompletionWindow.start(
        () -> 100L, Duration.ofNanos(50));
    final var finished = new FutureTask<Void>(() -> null);
    final Path complete = temporary.resolve("complete");

    KubernetesCriticalIoc.publishCompletion(complete, "execution-3", window, finished);

    assertEquals("execution-3", Files.readString(complete));
    Assertions.assertFalse(Files.exists(temporary.resolve("complete.next")));
    Assertions.assertFalse(finished.isCancelled());
  }

  @Test
  void cumulativePhaseBudgetsCannotRestartTheFixClientDeadline() throws Exception {
    final var clock = new AtomicLong();
    final var window = KubernetesCriticalIoc.CompletionWindow.start(
        clock::get, Duration.ofSeconds(285));
    final var finished = new FutureTask<Void>(() -> null);
    assertEquals(Duration.ofMinutes(2), window.remaining(
        Duration.ofMinutes(2), finished, "admission"));

    clock.set(Duration.ofSeconds(200).toNanos());
    assertEquals(Duration.ofSeconds(85), window.remaining(
        Duration.ofMinutes(2), finished, "persistence"));
    clock.set(Duration.ofSeconds(285).toNanos());
    assertThrows(TimeoutException.class, () -> window.remaining(
        Duration.ofMinutes(2), finished, "delivery"));
    Assertions.assertTrue(finished.isCancelled());
  }

  @Test
  void incompletePublicationAndRecoveryGatesCannotBlockPastSharedDeadline() {
    for (String phase : List.of("publication", "recovery")) {
      final var stalled = new CompletableFuture<Void>();
      final var finished = new FutureTask<Void>(() -> null);
      final var window = KubernetesCriticalIoc.CompletionWindow.start(
          () -> 0L, Duration.ofNanos(1));
      assertThrows(TimeoutException.class, () -> window.runBounded(phase,
          Duration.ofMinutes(2), finished, () -> {
            stalled.get();
            return null;
          }));
      Assertions.assertTrue(finished.isCancelled());
      Assertions.assertFalse(stalled.isDone());
    }
  }

  @Test
  void physicalCommandEvidenceMustMatchAdmissionAndCapturedSourceBoundary() throws Exception {
    final UUID account = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
    final var admission = json.readTree(
        """
        {"orderId":"order-1","commandId":"command-1","routingPartition":2}
        """);
    final var command = json.createObjectNode()
        .put("topic", "matching.commands")
        .put("partition", 2)
        .put("offset", 8)
        .put("physicalDeliveryCount", 1)
        .put("orderId", "order-1")
        .put("commandId", "command-1")
        .put("accountId", account.toString());
    final var before = json.readTree(
        """
        {"matchingCommands":{"partitions":[
          {"partition":0,"offset":0},{"partition":1,"offset":0},
          {"partition":2,"offset":8},{"partition":3,"offset":0},
          {"partition":4,"offset":0}]}}
        """);

    assertDoesNotThrow(() -> KubernetesCriticalIoc.requireCommandObservation(
        admission, command, before, account));
    command.put("offset", 7);
    assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
        admission, command, before, account));
    command.put("offset", 8).put("commandId", "wrong-command");
    assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
        admission, command, before, account));
    command.put("commandId", "command-1").put("physicalDeliveryCount", 0);
    assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
        admission, command, before, account));
  }

  @Nested
  class PhysicalIocContract {
    @Test
    void physicalCommandMustMatchDurableOutboxPayload() throws Exception {
      final var source = iocSource();
      final var expectation = iocExpectation();
      assertDoesNotThrow(() -> KubernetesCriticalIoc.requireCommandObservation(
          source.admission(), source.command(), source.before(), source.account(),
          expectation, source.event()));

      final var changed = source.command().deepCopy();
      changed.put("payloadSha256", "c".repeat(64));
      assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
          source.admission(), changed, source.before(), source.account(), expectation,
          source.event()));
      changed.remove("payloadSha256");
      assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
          source.admission(), changed, source.before(), source.account(), expectation,
          source.event()));
    }

    @Test
    void iocCommandRequiresExactPreparedFixAndDurableAdmissionFields() throws Exception {
      final var source = iocSource();
      final var expectation = iocExpectation();
      assertDoesNotThrow(() -> KubernetesCriticalIoc.requireCommandObservation(
          source.admission(), source.command(), source.before(), source.account(),
          expectation, source.event()));

      for (String field : List.of("orderType", "timeInForce", "side",
          "venueMic", "symbol", "tradingDay", "artifactContentSha256",
          "routingAlgorithmVersion", "tradingSessionId")) {
        final var changed = source.command().deepCopy();
        changed.put(field, "incorrect");
        assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
            source.admission(), changed, source.before(), source.account(), expectation,
            source.event()), field);
      }
      for (String field : List.of("quantityShares", "priceUnits")) {
        final var changed = source.command().deepCopy();
        changed.put(field, 1);
        assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
            source.admission(), changed, source.before(), source.account(), expectation,
            source.event()), field);
      }
      final var cancelled = source.command().deepCopy();
      cancelled.remove("orderType");
      assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
          source.admission(), cancelled, source.before(), source.account(), expectation,
          source.event()));
    }

    @Test
    void iocCommandRejectsAdmissionAndEventIdentityDriftEvenWithMatchingCommandId()
        throws Exception {
      final var source = iocSource();
      final var expectation = iocExpectation();
      for (String field : List.of("venueMic", "symbol", "side",
          "tradingDay", "artifactContentSha256", "routingAlgorithmVersion")) {
        final var changed = source.admission().deepCopy();
        changed.put(field, "incorrect");
        assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
            changed, source.command(), source.before(), source.account(), expectation,
            source.event()), field);
      }
      for (String field : List.of("quantityShares", "priceUnits")) {
        final var changed = source.admission().deepCopy();
        changed.put(field, 1);
        assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
            changed, source.command(), source.before(), source.account(), expectation,
            source.event()), field);
      }
      for (String field : List.of("tradingDay", "artifactContentSha256",
          "routingAlgorithmVersion", "tradingSessionId")) {
        final var changed = source.event().deepCopy();
        ((ObjectNode) changed.path("context")).put(field, "incorrect");
        assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
            source.admission(), source.command(), source.before(), source.account(), expectation,
            changed), field);
      }
      final var incorrectPosition = source.event().deepCopy();
      ((ObjectNode) incorrectPosition.path("context")).put("sourceInputOffset", 7);
      assertThrows(AssertionError.class, () -> KubernetesCriticalIoc.requireCommandObservation(
          source.admission(), source.command(), source.before(), source.account(), expectation,
          incorrectPosition));
    }

    private KubernetesCriticalIoc.IocCommandExpectation iocExpectation() {
      return new KubernetesCriticalIoc.IocCommandExpectation(
          "XTAI", "2330", 1000L, 569000L, "2026-11-29", "a".repeat(64), "routing-v1");
    }

    private IocSource iocSource() throws Exception {
      final var account = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
      final var admission = (ObjectNode) json.readTree(
          """
          {"orderId":"order-1","commandId":"command-1","routingPartition":2,
           "accountId":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "venueMic":"XTAI",
           "symbol":"2330", "side":"SIDE_BUY", "quantityShares":1000,
           "priceUnits":569000, "tradingDay":"2026-11-29",
           "artifactContentSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
           "routingAlgorithmVersion":"routing-v1"}
          """);
      admission.put("outboxPayloadSha256", "b".repeat(64));
      final var command = (ObjectNode) json.readTree(
          """
          {"topic":"matching.commands","partition":2,"offset":8,"physicalDeliveryCount":1,
           "orderId":"order-1","commandId":"command-1",
           "accountId":"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "venueMic":"XTAI",
           "symbol":"2330", "side":"SIDE_BUY", "quantityShares":1000,
           "priceUnits":569000,"orderType":"ORDER_TYPE_LIMIT","timeInForce":"TIME_IN_FORCE_IOC",
           "tradingDay":"2026-11-29", "tradingSessionId":"local-session",
           "artifactContentSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
           "routingAlgorithmVersion":"routing-v1"}
          """);
      command.put("payloadSha256", "b".repeat(64));
      final var before = json.readTree(
          """
          {"matchingCommands":{"partitions":[
            {"partition":0,"offset":0},{"partition":1,"offset":0},
            {"partition":2,"offset":8},{"partition":3,"offset":0},
            {"partition":4,"offset":0}]}}
          """);
      final var event = (ObjectNode) json.readTree(
          """
          {"context":{"sourceInputOffset":8,"tradingDay":"2026-11-29",
            "tradingSessionId":"local-session",
            "artifactContentSha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "routingAlgorithmVersion":"routing-v1"}}
          """);
      return new IocSource(admission, command, before, event, account);
    }

    private record IocSource(ObjectNode admission, ObjectNode command,
        JsonNode before, ObjectNode event, UUID account) {}
  }

  @Test
  void rejectsPartitionOutsideSelectedLocalProfile() throws Exception {
    final var admission = json.readTree("{\"routingPartition\":14}");
    assertThrows(AssertionError.class,
        () -> KubernetesCriticalIoc.requirePartition(
            admission, MatchingTopologyProfile.LOCAL_5_400));
    assertDoesNotThrow(
        () -> KubernetesCriticalIoc.requirePartition(
            json.readTree("{\"routingPartition\":4}"), MatchingTopologyProfile.LOCAL_5_400));
  }

  @Test
  void rejectsCompletionForDifferentMatchingEventEvenWhenOrderAndCommandMatch() throws Exception {
    final var admission =
        json.readTree(
            """
            {"orderId":"order-1","commandId":"command-1","clOrdId":"ioc-1",
             "accountId":"account-1","count":1,"routingPartition":14}
            """);
    final var observed =
        json.readTree(
            """
            {"orderId":"order-1","sourceCommandId":"command-1","eventId":"event-1",
             "eventType":"MATCHING_EVENT_TYPE_ORDER_CANCELLED","partition":14,"offset":5}
            """);
    final var terminal =
        json.readTree(
            """
            {"orderId":"order-1","lastEventId":"event-1"}
            """);
    final var delivery =
        json.createObjectNode()
            .put("eventId", "event-1")
            .put("sourcePartition", 14)
            .put("sourceOffset", 5)
            .put("execId", "exec-2");
    final var completed =
        json.readTree(
            """
            {"clOrdId":"ioc-1","accountId":"account-1","orderId":"O-ioc-1",
             "execId":"exec-2","terminalExecType":"4","terminalOrdStatus":"4","timeInForce":"3"}
            """);
    assertDoesNotThrow(
        () ->
            KubernetesCriticalIoc.assertCorrelation(
                admission, observed, terminal, delivery, completed));
    delivery.put("eventId", "event-2");
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesCriticalIoc.assertCorrelation(
                admission, observed, terminal, delivery, completed));
    delivery.put("eventId", "event-1").put("sourceOffset", 6);
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesCriticalIoc.assertCorrelation(
                admission, observed, terminal, delivery, completed));
  }
}
