package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/** Owns a public FIX IOC and its critical business observations without changing admission. */
final class KubernetesCriticalIoc {
  private static final Duration IOC_BUDGET = Duration.ofMinutes(2);
  private static final Duration FIX_RECEIPT_BUDGET = Duration.ofSeconds(90);
  // Release precedes the client's 300-second completion wait; reserve 15 seconds for handoff.
  private static final Duration FIX_COMPLETION_WINDOW = Duration.ofMinutes(5).minusSeconds(15);
  private final KubernetesBusinessEnvironment.PublicOrder context;
  private final KubernetesFixCredentials credentials;
  private final KubernetesMatchingEvents events;
  private final RestingBuyKubernetesTest.Order selected;
  private final UUID account;
  private final KubernetesPostgres postgres;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesCriticalIoc(
      KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials,
      KubernetesMatchingEvents events,
      RestingBuyKubernetesTest.Order selected,
      UUID account)
      throws Exception {
    this.context = context;
    this.credentials = credentials;
    this.events = events;
    this.selected = selected;
    this.account = account;
    postgres = new KubernetesPostgres(context.target());
  }

  /** Keeps the FIX initiator ready while the caller establishes and verifies its fault window. */
  void withPrepared(String orderKey, Path evidence, PreparedAction action) throws Exception {
    withPrepared(orderKey, evidence, false, action);
  }

  /** Enables one additional real FIX rejection while a critical consumer is fenced. */
  void withPrepared(String orderKey, Path evidence, boolean verifyPausedIngress,
      PreparedAction action) throws Exception {
    final var target = context.target();
    final var order =
        new RestingBuyKubernetesTest.Order(
            account, orderKey, selected.instrument(), selected.rule(), selected.route());
    final var path = Files.createDirectory(evidence.resolve("fix"));
    try (var forward =
            target
                .client()
                .forward("pod/" + target.gatewayPod(), 5001, path.resolve("forward.log"));
        var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      final var environment =
          new HashMap<>(
              RestingBuyKubernetesTest.clientEnvironment(path, credentials, order, forward.port()));
      environment.put("SIMPLEMATCH_LIVE_FIX_SIDE", "1");
      environment.put("SIMPLEMATCH_LIVE_FIX_TIME_IN_FORCE", "3");
      environment.put(
          "SIMPLEMATCH_RETAINED_FIX_STATE_DIR",
          target.run().evidence().resolve("fix/client-state").toString());
      environment.put("SIMPLEMATCH_RETAINED_FIX_RECOVERY", "false");
      environment.put("SIMPLEMATCH_RETAINED_FIX_CANCEL", "false");
      if (verifyPausedIngress) {
        environment.put("SIMPLEMATCH_RETAINED_FIX_REJECT_RELEASE",
            path.resolve("reject-release").toString());
        environment.put("SIMPLEMATCH_RETAINED_FIX_REJECT_EVIDENCE",
            path.resolve("rejected.json").toString());
      }
      final var client =
          new PreparedFixSubmission() {
            @Override
            protected String environmentValue(String name) {
              return environment.get(name);
            }
          };
      final Future<?> finished =
          executor.submit(
              () -> {
                client.runPreparedSubmission();
                return null;
              });
      try {
        RestingBuyKubernetesTest.awaitFile(path.resolve("ready"), finished);
        action.run(new Prepared(order, path, finished));
      } finally {
        finished.cancel(true);
      }
    }
  }

  /** Correlates the business observations of the submitted order. */
  static void assertCorrelation(
      JsonNode admission,
      JsonNode observed,
      JsonNode finalOrder,
      JsonNode delivery,
      JsonNode completed) {
    assertEquals(1, admission.path("count").asInt(-1));
    assertEquals(admission.required("orderId"), observed.required("orderId"));
    assertEquals(admission.required("commandId"), observed.required("sourceCommandId"));
    assertEquals(admission.required("orderId"), finalOrder.required("orderId"));
    assertEquals("MATCHING_EVENT_TYPE_ORDER_CANCELLED", observed.path("eventType").asText());
    assertEquals(observed.required("eventId"), finalOrder.required("lastEventId"));
    assertEquals(observed.required("eventId"), delivery.required("eventId"));
    assertEquals(
        admission.path("routingPartition").asInt(-1), observed.path("partition").asInt(-2));
    assertEquals(observed.path("partition").asInt(-1), delivery.path("sourcePartition").asInt(-2));
    assertEquals(observed.path("offset").asLong(-1), delivery.path("sourceOffset").asLong(-2));
    assertEquals(admission.required("accountId"), completed.required("accountId"));
    assertEquals(admission.required("clOrdId"), completed.required("clOrdId"));
    assertEquals("O-" + admission.path("clOrdId").asText(), completed.path("orderId").asText());
    assertEquals(delivery.required("execId"), completed.required("execId"));
    assertEquals("4", completed.path("terminalExecType").asText());
    assertEquals("4", completed.path("terminalOrdStatus").asText());
    assertEquals("3", completed.path("timeInForce").asText());
  }

  static int requirePartition(JsonNode admission, MatchingTopologyProfile profile) {
    final int partition = admission.path("routingPartition").asInt(-1);
    assertTrue(partition >= 0 && partition < profile.partitionCount(),
        "IOC admission has a partition outside the selected Matching topology");
    return partition;
  }

  /** Matches the physical Kafka command against the same persisted FIX admission boundary. */
  static void requireCommandObservation(JsonNode admission, JsonNode command, JsonNode before,
      UUID account) {
    final int partition = admission.path("routingPartition").asInt(-1);
    assertEquals("matching.commands", command.path("topic").asText());
    assertEquals(partition, command.path("partition").asInt(-1));
    assertEquals(admission.required("commandId"), command.required("commandId"));
    assertEquals(admission.required("orderId"), command.required("orderId"));
    assertEquals(account.toString(), command.path("accountId").asText());
    assertTrue(command.path("physicalDeliveryCount").asInt(0) >= 1,
        "Physical Kafka command delivery must be observed");
    final long start = before.path("matchingCommands").path("partitions")
        .get(partition).path("offset").asLong(-1);
    assertTrue(start >= 0 && command.path("offset").asLong(-1) >= start,
        "The observed physical command must follow the captured Kafka source boundary");
  }

  /** Rejects a physical command with the right ID but different public FIX business semantics. */
  static void requireCommandObservation(JsonNode admission, JsonNode command, JsonNode before,
      UUID account, IocCommandExpectation expected, JsonNode matchingEvent) {
    requireCommandObservation(admission, command, before, account);
    final String outboxHash = admission.path("outboxPayloadSha256").asText();
    assertTrue(outboxHash.matches("[0-9a-f]{64}"),
        "The durable Risk Outbox must contain a raw command payload");
    assertEquals(outboxHash, command.path("payloadSha256").asText(),
        "The physical Kafka command must match the durable Risk Outbox bytes");
    assertEquals("ORDER_TYPE_LIMIT", command.path("orderType").asText());
    assertEquals("TIME_IN_FORCE_IOC", command.path("timeInForce").asText());
    requireSourceField(admission, command, "venueMic", expected.venueMic());
    requireSourceField(admission, command, "symbol", expected.symbol());
    requireSourceField(admission, command, "side", "SIDE_BUY");
    requireSourceNumber(admission, command, "quantityShares", expected.quantityShares());
    requireSourceNumber(admission, command, "priceUnits", expected.priceUnits());
    requireSourceField(admission, command, "tradingDay", expected.tradingDay());
    requireSourceField(admission, command, "artifactContentSha256",
        expected.artifactContentSha256());
    requireSourceField(admission, command, "routingAlgorithmVersion",
        expected.routingAlgorithmVersion());
    final var context = matchingEvent.required("context");
    assertTrue(context.path("sourceInputOffset").isIntegralNumber(),
        "Matching Event source input offset must be a physical Kafka position");
    assertEquals(command.path("offset").asLong(-1),
        context.path("sourceInputOffset").longValue(),
        "Matching Event must identify the exact observed physical command offset");
    assertEquals(expected.tradingDay(), context.path("tradingDay").asText());
    assertEquals(expected.artifactContentSha256(),
        context.path("artifactContentSha256").asText());
    assertEquals(expected.routingAlgorithmVersion(),
        context.path("routingAlgorithmVersion").asText());
    final String session = context.path("tradingSessionId").asText();
    assertTrue(!session.isBlank(), "Matching Event trading session must be present");
    assertEquals(session, command.path("tradingSessionId").asText());
  }

  /** Expected values are derived from the prepared public FIX order and approved artifact. */
  record IocCommandExpectation(String venueMic, String symbol, long quantityShares,
      long priceUnits, String tradingDay, String artifactContentSha256,
      String routingAlgorithmVersion) {}

  private static void requireSourceField(JsonNode admission, JsonNode command,
      String field, String expected) {
    assertEquals(expected, admission.path(field).asText(), "Admission " + field);
    assertEquals(expected, command.path(field).asText(), "Physical command " + field);
  }

  private static void requireSourceNumber(JsonNode admission, JsonNode command,
      String field, long expected) {
    assertTrue(admission.path(field).isIntegralNumber(), "Admission " + field + " must be numeric");
    assertTrue(command.path(field).isIntegralNumber(),
        "Physical command " + field + " must be numeric");
    assertEquals(expected, admission.path(field).longValue(), "Admission " + field);
    assertEquals(expected, command.path(field).longValue(), "Physical command " + field);
  }

  /** One release-anchored deadline shorter than the FIX client's unmodified 300-second limit. */
  static final class CompletionWindow {
    private final LongSupplier monotonicClock;
    private final long deadlineNanos;

    private CompletionWindow(LongSupplier monotonicClock, Duration duration) {
      this.monotonicClock = Objects.requireNonNull(monotonicClock);
      if (duration.isZero() || duration.isNegative()
          || duration.compareTo(FIX_COMPLETION_WINDOW) > 0) {
        throw new IllegalArgumentException("FIX completion window must fit within 285 seconds");
      }
      deadlineNanos = monotonicClock.getAsLong() + duration.toNanos();
    }

    static CompletionWindow start() {
      return start(System::nanoTime, FIX_COMPLETION_WINDOW);
    }

    /** Injects a monotonic clock for deterministic expiry tests, never for a Live fixture. */
    static CompletionWindow start(LongSupplier clock, Duration duration) {
      return new CompletionWindow(clock, duration);
    }

    Duration remaining(Duration stageLimit, Future<?> client, String phase)
        throws TimeoutException {
      if (stageLimit.isZero() || stageLimit.isNegative()) {
        throw new IllegalArgumentException("FIX observation stage limit must be positive");
      }
      final long nanos = deadlineNanos - monotonicClock.getAsLong();
      if (nanos <= 0L) {
        client.cancel(true);
        throw new TimeoutException("Prepared FIX completion deadline expired during " + phase);
      }
      return Duration.ofNanos(Math.min(nanos, stageLimit.toNanos()));
    }

    /** Interrupts an incomplete Kafka, PostgreSQL, or external future gate on deadline expiry. */
    <T> T runBounded(String phase, Duration stageLimit, Future<?> client, Callable<T> action)
        throws Exception {
      final long available = remaining(stageLimit, client, phase).toNanos();
      final var task = new FutureTask<>(action);
      Thread.ofVirtual().start(task);
      try {
        final T outcome = task.get(available, TimeUnit.NANOSECONDS);
        remaining(stageLimit, client, phase);
        return outcome;
      } catch (TimeoutException timeout) {
        client.cancel(true);
        throw new TimeoutException("Prepared FIX observation exceeded the deadline: " + phase);
      } catch (InterruptedException interrupted) {
        client.cancel(true);
        Thread.currentThread().interrupt();
        throw interrupted;
      } catch (ExecutionException execution) {
        throw taskFailure(execution);
      } finally {
        task.cancel(true);
      }
    }

    /** Retains the original checked-exception and fatal-error propagation from the bounded task. */
    private static Exception taskFailure(ExecutionException execution) {
      if (execution.getCause() instanceof Exception cause) {
        return cause;
      }
      if (execution.getCause() instanceof Error failure) {
        throw failure;
      }
      return new IllegalStateException("Prepared FIX observer failed", execution);
    }
  }

  /** Never creates a client completion signal after the shared deadline has expired. */
  static void publishCompletion(Path complete, String execId, CompletionWindow window,
      Future<?> client) throws Exception {
    final Path staged = complete.resolveSibling(complete.getFileName() + ".next");
    window.remaining(Duration.ofSeconds(1), client, "FIX completion handoff");
    try {
      requireClientActive(client);
      Files.writeString(staged, execId);
      window.remaining(Duration.ofSeconds(1), client, "FIX completion handoff");
      requireClientActive(client);
      Files.move(staged, complete, StandardCopyOption.ATOMIC_MOVE);
    } catch (Exception | Error failure) {
      try {
        Files.deleteIfExists(staged);
      } catch (Exception cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  private static void requireClientActive(Future<?> client) throws Exception {
    if (client.isDone()) {
      client.get();
      throw new IllegalStateException("Prepared FIX client stopped before completion handoff");
    }
  }

  @FunctionalInterface
  interface PreparedAction {
    void run(Prepared prepared) throws Exception;
  }

  /** Allows the caller to finish a critical fault before starting Kafka event observation. */
  @FunctionalInterface
  interface EventObservationGate {
    void await() throws Exception;
  }

  /** Scoped IOC submission. The caller owns the fault window and its evidence. */
  final class Prepared {
    private final RestingBuyKubernetesTest.Order order;
    private final Path path;
    private final Future<?> finished;

    private Prepared(RestingBuyKubernetesTest.Order order, Path path, Future<?> finished) {
      this.order = order;
      this.path = path;
      this.finished = finished;
    }

    JsonNode positions() throws Exception {
      return events.positions();
    }

    /** Observes a second external FIX order, not a synthetic Gateway status assertion. */
    JsonNode rejectSecondFixOrder() throws Exception {
      Files.writeString(path.resolve("reject-release"), "reject\n");
      RestingBuyKubernetesTest.awaitFile(path.resolve("rejected.json"), finished);
      return json.readTree(path.resolve("rejected.json").toFile());
    }

    /**
     * Releases the prepared IOC and observes its durable completion through existing interfaces.
     */
    Map<String, JsonNode> releaseAndObserve(JsonNode before, String observationPhase)
        throws Exception {
      return releaseAndObserve(before, observationPhase, () -> {}, event -> {}, () -> {});
    }

    /** Waits for the publication and recovery boundaries before their respective observations. */
    Map<String, JsonNode> releaseAndObserve(JsonNode before, String observationPhase,
        EventObservationGate observationGate, Consumer<JsonNode> onEventObserved,
        EventObservationGate recoveryGate)
        throws Exception {
      final var variables =
          Map.of(
              "account_id",
              order.account().toString(),
              "cl_ord_id",
              order.clOrdId(),
              "trading_day",
              context.settings().day().toString());
      final CompletionWindow completionWindow = CompletionWindow.start();
      Files.writeString(path.resolve("release"), "release\n");
      completionWindow.runBounded("initial FIX receipt", FIX_RECEIPT_BUDGET, finished, () -> {
        RestingBuyKubernetesTest.awaitFile(path.resolve("receipt.json"), finished);
        return null;
      });
      final var receipt = json.readTree(path.resolve("receipt.json").toFile());
      assertEquals(order.account().toString(), receipt.path("accountId").asText());
      assertEquals(order.clOrdId(), receipt.path("clOrdId").asText());
      final var admission = completionWindow.runBounded("admission", IOC_BUDGET, finished,
          () -> postgres.await(
              Files.readString(
                  context
                      .settings()
                      .root()
                      .resolve(
                          "scripts/end-to-end/critical-consumers/sql/resting-buy-admission.sql")),
              variables,
              data -> "ACCEPTED".equals(data.path("state").asText()),
              completionWindow.remaining(IOC_BUDGET, finished, "admission")));
      assertEquals(order.account().toString(), admission.path("accountId").asText());
      assertEquals(order.clOrdId(), admission.path("clOrdId").asText());
      assertEquals(order.route().partitionId(), admission.path("routingPartition").asInt(-1));
      assertEquals(1, admission.path("outboxCount").asInt(-1));
      final int partition = requirePartition(admission, KubernetesExpectedTopology.from(context));
      final long start =
          before.path("matchingEvents").path("partitions").get(partition).path("offset").asLong(-1);
      assertTrue(start >= 0, "The Kafka observer must capture a valid Matching Event start offset");
      completionWindow.runBounded("publication gate", IOC_BUDGET, finished, () -> {
        observationGate.await();
        return null;
      });
      final var observed = completionWindow.runBounded("Matching Event", IOC_BUDGET, finished,
          () -> events.observeAccepted(admission, start, observationPhase,
              before.path("matchingCommands")));
      assertEquals(admission.path("orderId"), observed.path("orderId"));
      assertEquals(admission.path("commandId"), observed.path("sourceCommandId"));
      final var command = completionWindow.runBounded("Matching Command", IOC_BUDGET, finished,
          () -> events.commandObservation(observationPhase));
      final var reference = context.input().artifact();
      requireCommandObservation(admission, command, before, order.account(),
          new IocCommandExpectation(order.instrument().instrument().venueMic(),
              order.instrument().instrument().symbol(), order.rule().boardLotShares(),
              order.instrument().referencePriceUnits(), context.settings().day().toString(),
              reference.identity().contentSha256(),
              reference.artifact().metadata().routingAlgorithmVersion()), observed);
      completionWindow.runBounded("Matching Event callback", IOC_BUDGET, finished, () -> {
        onEventObserved.accept(observed);
        return null;
      });
      completionWindow.runBounded("persistence recovery gate", IOC_BUDGET, finished, () -> {
        recoveryGate.await();
        return null;
      });
      final var finalOrder = completionWindow.runBounded("terminal PG state", IOC_BUDGET,
          finished, () -> postgres.await(
              """
              SELECT json_build_object('orderId', p.order_id, 'status', p.status,
                'filled', p.cumulative_quantity_shares, 'leaves', p.leaves_quantity_shares,
                'reserved', r.reserved_notional, 'remaining', r.remaining_quantity,
                'reservation', r.status, 'lastEventId', encode(p.last_event_id, 'hex'),
                'persistenceCount', (SELECT count(*) FROM persistence.matching_event_inbox
                  WHERE event_id = p.last_event_id),
                'accountCount', (SELECT count(*) FROM account_service.matching_event_inbox
                  WHERE event_id = p.last_event_id),
                'fixCount', (SELECT count(*) FROM quickfix_gateway.matching_event_inbox
                  WHERE event_id = p.last_event_id),
                'persistencePayloadSha256', (SELECT encode(payload_sha256, 'hex')
                  FROM persistence.matching_event_inbox WHERE event_id = p.last_event_id),
                'accountPayloadSha256', (SELECT encode(payload_sha256, 'hex')
                  FROM account_service.matching_event_inbox WHERE event_id = p.last_event_id),
                'fixPayloadSha256', (SELECT encode(payload_sha256, 'hex')
                  FROM quickfix_gateway.matching_event_inbox WHERE event_id = p.last_event_id))::text
              FROM persistence.matching_order_projections p
              JOIN account_service.account_reservations r ON r.order_id = p.order_id
              WHERE p.order_id = :'order_id'::uuid;
              """,
              Map.of("order_id", admission.path("orderId").asText()),
              data ->
                  "CANCELLED".equals(data.path("status").asText())
                      && "RESERVATION_STATUS_RELEASED".equals(data.path("reservation").asText())
                      && data.path("persistenceCount").asInt() == 1
                      && data.path("accountCount").asInt() == 1
                      && data.path("fixCount").asInt() == 1,
              completionWindow.remaining(IOC_BUDGET, finished, "terminal PG state")));
      assertEquals(0, finalOrder.path("filled").asLong(-1));
      // An IOC terminal cancellation records the unfilled quantity as terminal
      // leaves; it is not a live resting quantity after reservation release.
      assertEquals(order.rule().boardLotShares(), finalOrder.path("leaves").asLong(-1));
      assertEquals(0, finalOrder.path("remaining").asLong(-1));
      assertEquals(0, new BigDecimal(finalOrder.path("reserved").asText()).signum());
      final String payloadHash = observed.path("payloadSha256").asText();
      assertTrue(payloadHash.matches("[0-9a-f]{64}"),
          "The Matching Event payload SHA-256 must contain 64 lowercase hexadecimal characters");
      for (String owner : List.of("persistence", "account", "fix")) {
        assertEquals(payloadHash, finalOrder.path(owner + "PayloadSha256").asText());
      }
      final var delivery = completionWindow.runBounded("FIX SENT PG state", IOC_BUDGET,
          finished, () -> postgres.await(
              """
              SELECT json_build_object('execId', exec_id, 'status', status,
                'eventId', encode(event_id, 'hex'),
                'sourcePartition', source_partition, 'sourceOffset', source_offset)::text
              FROM quickfix_gateway.fix_delivery_intents
              WHERE recipient_order_id = :'order_id'::uuid AND status = 'SENT'
              ORDER BY source_offset DESC LIMIT 1;
              """,
              Map.of("order_id", admission.path("orderId").asText()),
              data -> "SENT".equals(data.path("status").asText()),
              completionWindow.remaining(IOC_BUDGET, finished, "FIX SENT PG state")));
      publishCompletion(path.resolve("complete"), delivery.path("execId").asText(),
          completionWindow, finished);
      completionWindow.runBounded("completed FIX receipt", FIX_RECEIPT_BUDGET, finished, () -> {
        RestingBuyKubernetesTest.awaitFile(path.resolve("completed.json"), finished);
        return null;
      });
      finished.get(completionWindow.remaining(Duration.ofSeconds(60), finished,
          "FIX client exit").toNanos(), TimeUnit.NANOSECONDS);
      completionWindow.remaining(Duration.ofSeconds(1), finished, "FIX client exit");
      final var completed = json.readTree(path.resolve("completed.json").toFile());
      assertCorrelation(admission, observed, finalOrder, delivery, completed);
      final var after = completionWindow.runBounded("Kafka final offsets", IOC_BUDGET,
          finished, events::positions);
      assertTrue(
          after.path("matchingEvents").path("partitions").get(partition).path("offset").asLong(-1)
              > observed.path("offset").asLong(-1));
      final var quarantine = completionWindow.runBounded("critical quarantine PG state",
          IOC_BUDGET, finished, () -> postgres.execute(
              """
              SELECT (SELECT count(*) FROM persistence.matching_consumer_quarantines
                WHERE status = 'QUARANTINED') +
                (SELECT count(*) FROM account_service.matching_event_consumer_quarantines
                WHERE status = 'QUARANTINED') +
                (SELECT count(*) FROM quickfix_gateway.matching_consumer_quarantines
                WHERE status = 'QUARANTINED');
              """,
              Map.of(), completionWindow.remaining(IOC_BUDGET, finished,
                  "critical quarantine PG state")));
      assertEquals("0", quarantine.strip(),
          "The combined critical consumer quarantine count must be zero");
      return Map.of(
          "admission",
          admission,
          "matchingCommand",
          command,
          "matchingEvent",
          observed,
          "persistenceAccount",
          finalOrder,
          "fixDelivery",
          delivery,
          "sourceBefore",
          before,
          "sourceAfter",
          after);
    }
  }
}
