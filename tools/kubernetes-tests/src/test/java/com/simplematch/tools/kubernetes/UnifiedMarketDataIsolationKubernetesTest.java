package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Focused #270 run-owned fault seam: public FIX and critical custody outlive Market Data. */
@Tag("kubernetes-live")
@Tag("unified-market-data-focused")
class UnifiedMarketDataIsolationKubernetesTest {
  private static final Duration BUDGET = Duration.ofMinutes(2);
  private static final String WORKLOAD = "unified-market-data";
  @TempDir Path privateFiles;

  @Test
  void publicFixIocRemainsDurableWhileOnlyUnifiedMarketDataIsFenced() throws Exception {
    final var selected = KubernetesSettings.selected();
    assertEquals(
        KindMode.DISPOSABLE,
        selected.mode(),
        "Issue #270 requires Kubernetes mode DISPOSABLE before resource creation");
    assertEquals(MatchingTopologyProfile.LOCAL_5_400, selected.topologyProfile());
    final UUID buyer = UUID.randomUUID();
    final UUID seller = UUID.randomUUID();
    try (var credentials =
        KubernetesFixCredentials.create(privateFiles.resolve("fix"), buyer, seller)) {
      final var environment = new KubernetesBusinessEnvironment(credentials, buyer, seller);
      VerificationRun.verify(
          environment.request(),
          environment,
          run -> {
            final var context = environment.publicOrder();
            assertEquals(
                KindMode.DISPOSABLE,
                context.settings().mode(),
                "Issue #270 requires DISPOSABLE Kubernetes mode");
            assertEquals(MatchingTopologyProfile.LOCAL_5_400, context.settings().topologyProfile());
            final var evidence = Files.createDirectory(run.evidence().resolve("unified-isolation"));
            final var order = RestingBuyKubernetesTest.order(context, buyer);
            final var postgres = new KubernetesPostgres(context.target());
            provisionSeller(context, postgres, order, seller);
            verify(context, credentials, order, seller, evidence);
            environment.verifyRuntime(run);
          });
    }
  }

  /** Reuses the full fault scenario inside the already deployed mandatory public FIX test. */
  static void verify(
      KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials,
      RestingBuyKubernetesTest.Order order,
      UUID account,
      Path evidence) throws Exception {
    final var target = context.target();
    final String runId = target.run().runId();
    final var postgres = new KubernetesPostgres(target);
    final var fixture = new IsolationFixture(context, credentials, order, account, evidence);
    context.admission().open(target, "unified-isolation-initial");
    final var admissionHistory = new KubernetesGatewayAdmissionAudit(postgres);
    writeObservation(evidence.resolve("gateway-audit-before.json"), admissionHistory.baseline());
    verifyOptionalIsolation(fixture, postgres);
    final var optionalAudit = admissionHistory.snapshot();
    writeObservation(evidence.resolve("gateway-audit-optional.json"), optionalAudit);
    KubernetesGatewayAdmissionAudit.requireUnchanged(admissionHistory.baseline(), optionalAudit);
    try (var events = new KubernetesMatchingEvents(context, "critical-observer-umd-critical")) {
      verifySoleCriticalConsumerRecovery(context, fixture.ioc(events), events, order, account,
          postgres, evidence, runId);
    }
    final var criticalAudit = admissionHistory.snapshot();
    writeObservation(evidence.resolve("gateway-audit-critical.json"), criticalAudit);
    UnifiedMarketDataIsolationAssertions.requireSingleCriticalPause(optionalAudit, criticalAudit);
    final var finalGateway = awaitGatewayState(context,
        evidence.resolve("gateway-critical-restored.log"), GatewayPhase.RECOVERED);
    UnifiedMarketDataIsolationAssertions.requireRecoveredReadiness(finalGateway);
    context.admission().open(target, "unified-critical-operator-reopen");
    observeIoc(fixture, "critical-reopened");
    assertOpen(context, evidence.resolve("gateway-critical-reopened.log"));
    writeObservation(evidence.resolve("gateway-audit-reopened.json"), admissionHistory.snapshot());
    new LocalMemoryEvidence(context.settings(), target).sample("critical-reopened");
    try (var events = new KubernetesMatchingEvents(context, "critical-observer-umd-source")) {
      verifyUnifiedSource(context, events, postgres, evidence);
    }
  }

  private record IsolationFixture(KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials, RestingBuyKubernetesTest.Order order,
      UUID account, Path evidence) {
    KubernetesCriticalIoc ioc(KubernetesMatchingEvents events) throws Exception {
      return new KubernetesCriticalIoc(context, credentials, events, order, account);
    }
  }

  private static void verifyOptionalIsolation(IsolationFixture fixture, KubernetesPostgres postgres)
      throws Exception {
    final var context = fixture.context();
    final var target = context.target();
    final var evidence = fixture.evidence();
    final var runId = target.run().runId();
    final var deployment = target.client().read("get", "deployment", WORKLOAD, "-o", "json");
    requireOwned(deployment, runId);
    assertEquals(1, deployment.at("/spec/replicas").asInt());
    assertOpen(context, evidence.resolve("gateway-baseline.log"));
    observeIoc(fixture, "unified-baseline");
    final var memory = new LocalMemoryEvidence(context.settings(), target);
    memory.sample("unified-baseline");
    final var observedMatching = new AtomicReference<JsonNode>();
    final var impaired = Files.createDirectory(evidence.resolve("unified-impaired"));
    try {
      try (var events = new KubernetesMatchingEvents(context, "critical-observer-umd-impaired")) {
        fixture.ioc(events).withPrepared("UMD-IMPAIRED-" + runId, impaired, prepared -> {
          final var before = prepared.positions();
          scale(target, WORKLOAD, 0);
          awaitReplicaCount(target, WORKLOAD, 0, runId);
          assertOpen(context, evidence.resolve("gateway-impaired.log"));
          final var facts = prepared.releaseAndObserve(before, "unified-fenced");
          Files.write(impaired.resolve("facts.json"), new ObjectMapper().writeValueAsBytes(facts));
          observedMatching.set(facts.get("matchingEvent").deepCopy());
          awaitReplicaCount(target, WORKLOAD, 0, runId);
          assertOpen(context, evidence.resolve("gateway-protected.log"));
        });
      }
      memory.sample("unified-protected");
    } finally {
      scale(target, WORKLOAD, 1);
    }
    awaitReplicaCount(target, WORKLOAD, 1, runId);
    awaitUnifiedEvent(postgres, java.util.Objects.requireNonNull(observedMatching.get()),
        evidence.resolve("unified-restored-inbox.json"));
    assertOpen(context, evidence.resolve("gateway-restored.log"));
    observeIoc(fixture, "unified-recovered");
    assertOpen(context, evidence.resolve("gateway-recovered.log"));
    memory.sample("unified-recovered");
  }

  private static void observeIoc(IsolationFixture fixture, String phase) throws Exception {
    final var directory = Files.createDirectory(fixture.evidence().resolve(phase));
    final String runId = fixture.context().target().run().runId();
    try (var events = new KubernetesMatchingEvents(fixture.context(), "observer-" + phase)) {
      fixture.ioc(events).withPrepared("UMD-" + phase + "-" + runId, directory, prepared -> {
        final var facts = prepared.releaseAndObserve(prepared.positions(), phase);
        Files.write(directory.resolve("facts.json"), new ObjectMapper().writeValueAsBytes(facts));
      });
    }
  }

  private static void awaitUnifiedEvent(KubernetesPostgres postgres, JsonNode matching,
      Path evidence)
      throws Exception {
    assertTrue(matching.path("payloadSha256").asText().matches("[0-9a-f]{64}"));
    final var latest = postgres.await(
        """
        SELECT json_build_object(
          'progress', p.expected_next_offset,
          'prefixLength', octet_length(p.prefix_sha256),
          'matched', EXISTS (SELECT 1 FROM unified_market_data.unified_source_inbox i
            WHERE i.partition_id = :'partition'::integer
              AND i.offset_value = :'offset'::bigint
              AND encode(i.event_id,'hex') = :'event_id'
              AND encode(i.payload_sha256,'hex') = :'payload_sha256'))::text
        FROM unified_market_data.unified_partition_progress p
        WHERE p.partition_id = :'partition'::integer;
        """, Map.of("partition", matching.path("partition").asText(),
            "offset", matching.path("offset").asText(),
            "event_id", matching.path("eventId").asText(),
            "payload_sha256", matching.path("payloadSha256").asText()),
        result -> result.path("matched").asBoolean()
            && result.path("prefixLength").asInt() == 32
            && result.path("progress").asLong(-1) > matching.path("offset").asLong(-1), BUDGET);
    assertTrue(latest.path("matched").asBoolean(),
        "The resumed Unified source must include the observed Matching Event");
    writeObservation(evidence, latest);
  }

  private static void verifyUnifiedSource(KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesMatchingEvents events, KubernetesPostgres postgres, Path evidence)
      throws Exception {
    final var reference = context.input().artifact();
    final var barriers = events.initialOpenBarriers();
    writeObservation(evidence.resolve("initial-open-barriers.json"), barriers);
    KubernetesInitialOpenBarrierProof.requirePhysicalInitialBoundary(barriers,
        new KubernetesInitialOpenBarrierProof.ApprovedSource(context.settings().day().toString(),
            reference.identity().contentSha256(),
            reference.artifact().metadata().routingAlgorithmVersion()));
    final var sourceProof =
        new KubernetesUnifiedSourceCompletenessOracle(events, postgres).verify();
    assertEquals(5, sourceProof.partitions().size(),
        "All five physical Kafka source partitions must be reconciled");
    Files.write(evidence.resolve("unified-source-proof.json"),
        new ObjectMapper().writeValueAsBytes(sourceProof), StandardOpenOption.CREATE_NEW,
        StandardOpenOption.WRITE);
  }

  private static void verifySoleCriticalConsumerRecovery(
      KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesCriticalIoc ioc,
      KubernetesMatchingEvents events,
      RestingBuyKubernetesTest.Order order,
      UUID criticalAccount,
      KubernetesPostgres postgres,
      Path evidence,
      String runId)
      throws Exception {
    final var target = context.target();
    final String persistence = "persistence";
    final String clOrdId = "UMD270-CRITICAL-" + runId;
    final var preFaultAudit = new KubernetesGatewayAdmissionAudit(postgres);
    final var connectors = new KubernetesConnectors(target);
    try {
      connectors.setState("risk-service-outbox", "PAUSED");
      ioc.withPrepared(
          clOrdId,
          Files.createDirectory(evidence.resolve("critical-consumer")),
          true,
          prepared -> {
            final var before = prepared.positions();
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
              final var publicationReady = new CompletableFuture<Void>();
              final var sourceEvent = new CompletableFuture<JsonNode>();
              final var persistenceReady = new CompletableFuture<Void>();
              final Future<Map<String, JsonNode>> completion =
                  executor.submit(() -> {
                    try {
                      return prepared.releaseAndObserve(
                          before,
                          "critical-consumer-recovery",
                          () -> publicationReady.get(),
                          sourceEvent::complete,
                          () -> persistenceReady.get());
                    } catch (Exception | Error failure) {
                      sourceEvent.completeExceptionally(failure);
                      throw failure;
                    }
                  });
              try {
                final var accepted =
                    postgres.await(
                        """
                        SELECT json_build_object(
                          'orderId', order_id, 'commandId', command_id,
                          'routingPartition', routing_partition, 'state', state)::text
                        FROM risk_service.admission_journal
                        WHERE cl_ord_id = :'cl_ord_id';
                        """,
                        Map.of("cl_ord_id", clOrdId),
                        value -> "ACCEPTED".equals(value.path("state").asText()),
                        BUDGET);
                UnifiedMarketDataIsolationAssertions.requireCommandsHeld(
                    before, events.positions());
                assertOpen(context, evidence.resolve("gateway-critical-before-fence.log"));
                assertEquals(
                    preFaultAudit.baseline(),
                    preFaultAudit.snapshot(),
                    "Gateway audit changed before the Persistence fault");
                try {
                  scale(target, persistence, 0);
                  awaitReplicaCount(target, persistence, 0, runId);
                  connectors.setState("risk-service-outbox", "RUNNING");
                  publicationReady.complete(null);
                  observeExactCriticalEvent(
                      order.route().partitionId(),
                      before,
                      accepted,
                      sourceEvent.get(BUDGET.toSeconds(), TimeUnit.SECONDS));
                  final String sourceOrderId = accepted.path("orderId").asText();
                  final var absent =
                      postgres.execute(
                          """
                          SELECT count(*) FROM persistence.matching_order_projections
                          WHERE order_id = :'order_id'::uuid;
                          """,
                          Map.of("order_id", sourceOrderId));
                  assertEquals(
                      "0",
                      absent.strip(),
                      "The Persistence order projection count must be zero "
                          + "while the Persistence Pod is stopped");
                  awaitGatewayState(
                      context,
                      evidence.resolve("gateway-critical-fenced.log"),
                      GatewayPhase.FENCED);
                  final var commandsBeforeRejection =
                      events.positions().path("matchingCommands").deepCopy();
                  final var rejected = prepared.rejectSecondFixOrder();
                  UnifiedMarketDataIsolationAssertions.requirePausedFixRejection(
                      rejected, clOrdId, criticalAccount);
                  final String rejectedAdmissions =
                      postgres
                          .execute(
                              """
                              SELECT count(*) FROM risk_service.admission_journal
                              WHERE account_id = :'account_id'::uuid AND cl_ord_id = :'cl_ord_id';
                              """,
                              Map.of(
                                  "account_id",
                                  criticalAccount.toString(),
                                  "cl_ord_id",
                                  "REJ-" + clOrdId))
                          .strip();
                  assertEquals(
                      "0",
                      rejectedAdmissions,
                      "A public FIX order rejected during the critical pause must not be admitted");
                  assertEquals(
                      commandsBeforeRejection,
                      events.positions().path("matchingCommands"),
                      "The rejected FIX order must not publish a Matching command");
                } finally {
                  scale(target, persistence, 1);
                }
                awaitReplicaCount(target, persistence, 1, runId);
                persistenceReady.complete(null);
                final var result = completion.get(BUDGET.toSeconds(), TimeUnit.SECONDS);
                Files.write(evidence.resolve("critical-recovery-facts.json"),
                    new ObjectMapper().writeValueAsBytes(result), StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE);
                assertEquals(
                    1, result.get("persistenceAccount").path("persistenceCount").asInt(-1));
              } finally {
                persistenceReady.completeExceptionally(
                    new IllegalStateException("Persistence recovery was not confirmed"));
                publicationReady.completeExceptionally(
                    new IllegalStateException(
                        "The test did not open the Matching Event observation gate"));
                completion.cancel(true);
                connectors.setState("risk-service-outbox", "RUNNING");
              }
            }
          });
    } finally {
      connectors.setState("risk-service-outbox", "RUNNING");
    }
  }

  private static void observeExactCriticalEvent(
      int partition, JsonNode before, JsonNode accepted, JsonNode observed) throws Exception {
    assertEquals(partition, accepted.path("routingPartition").asInt(-1));
    final long initial =
        before.path("matchingEvents").path("partitions").get(partition).path("offset").asLong(-1);
    assertTrue(initial >= 0, "The Kafka observer must capture the Matching Event start offset");
    assertEquals(accepted.path("commandId"), observed.path("sourceCommandId"));
    assertEquals(accepted.path("orderId"), observed.path("orderId"));
    assertEquals(partition, observed.path("partition").asInt(-1));
    assertTrue(observed.path("offset").asLong(-1) >= initial);
  }

  private static void provisionSeller(
      KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesPostgres postgres,
      RestingBuyKubernetesTest.Order order,
      UUID seller)
      throws Exception {
    postgres.execute(
        Files.readString(
            context
                .settings()
                .root()
                .resolve("scripts/end-to-end/critical-consumers/sql/account-limit-fixture.sql")),
        Map.of(
            "account_id", seller.toString(),
            "trading_day", context.settings().day().toString(),
            "now_ms", Long.toString(System.currentTimeMillis())));
    postgres.execute(
        """
        INSERT INTO account_service.account_positions (
          account_id, symbol, long_qty, short_qty, reserved_long_qty,
          reserved_short_qty, updated_at_unix_ms, version
        ) VALUES (
          :'account_id'::uuid, :'symbol', :'quantity'::bigint, 0, 0, 0, :'now_ms'::bigint, 0);
        """,
        Map.of(
            "account_id", seller.toString(),
            "symbol", order.instrument().instrument().symbol(),
            "quantity", Long.toString(order.rule().boardLotShares()),
            "now_ms", Long.toString(System.currentTimeMillis())));
  }

  private static void requireOwned(JsonNode deployment, String runId) {
    assertEquals(
        runId,
        deployment.path("metadata").path("labels").path(OwnedNamespace.OWNER_LABEL).asText());
    assertFalse(deployment.at("/metadata/uid").asText().isBlank());
    assertEquals("Recreate", deployment.at("/spec/strategy/type").asText());
  }

  private static void scale(KubernetesScenarioTarget target, String workload, int count)
      throws Exception {
    requireOwned(
        target.client().read("get", "deployment", workload, "-o", "json"), target.run().runId());
    target
        .client()
        .execute("", Duration.ofSeconds(30), "scale", "deployment", workload, "--replicas=" + count)
        .checked();
  }

  private static void awaitReplicaCount(
      KubernetesScenarioTarget target, String workload, int expected, String runId)
      throws Exception {
    final long deadline = System.nanoTime() + BUDGET.toNanos();
    do {
      final var pods =
          target
              .client()
              .read(
                  "get",
                  "pods",
                  "-l",
                  "app.kubernetes.io/name="
                      + workload
                      + ","
                      + OwnedNamespace.OWNER_LABEL
                      + "="
                      + runId,
                  "-o",
                  "json")
              .path("items");
      final var deployment = target.client().read("get", "deployment", workload, "-o", "json");
      requireOwned(deployment, runId);
      if (deployment.at("/status/readyReplicas").asInt() == expected
          && pods.size() == expected
          && deployment.at("/spec/replicas").asInt(-1) == expected) {
        return;
      }
      Thread.sleep(200);
    } while (System.nanoTime() < deadline);
    throw new IllegalStateException("Owned Unified Market Data did not reach expected replicas");
  }

  private static void assertOpen(KubernetesBusinessEnvironment.PublicOrder context, Path evidence)
      throws Exception {
    final var state = GatewayStatus.gatewayStatus(context, evidence);
    writeGatewayStatus(evidence, state);
    assertEquals("OPEN", state.path("gateState").asText());
    assertTrue(state.path("tradingSystemStatus").path("openEligible").asBoolean());
  }

  private enum GatewayPhase {
    FENCED,
    RECOVERED
  }

  /** The same bounded observer checks both the failed and recovered critical readiness contract. */
  private static JsonNode awaitGatewayState(
      KubernetesBusinessEnvironment.PublicOrder context, Path evidence, GatewayPhase phase)
      throws Exception {
    final var budget = OperationBudget.start(BUDGET);
    final var target = context.target();
    try (var forward = target.client().forward("pod/" + target.gatewayPod(), 8080, evidence)) {
      while (true) {
        final JsonNode state =
            context.admission().status(forward.port(), budget.remaining(Duration.ofSeconds(15)));
        if (phase == GatewayPhase.FENCED
            && "NEW_ORDERS_PAUSED".equals(state.path("gateState").asText())) {
          writeGatewayStatus(evidence, state);
          UnifiedMarketDataIsolationAssertions.requireGatePaused(state);
          assertFalse(
              state.path("tradingSystemStatus").path("openEligible").asBoolean(true),
              "The critical consumer outage must make admission ineligible");
          return state;
        }
        if (phase == GatewayPhase.RECOVERED) {
          UnifiedMarketDataIsolationAssertions.requireGatePaused(state);
          final JsonNode system = state.path("tradingSystemStatus");
          if ("OPEN_ELIGIBLE".equals(system.path("readiness").asText())
              || system.path("openEligible").asBoolean(false)) {
            writeGatewayStatus(evidence, state);
            UnifiedMarketDataIsolationAssertions.requireRecoveredReadiness(state);
            return state;
          }
        }
        Thread.sleep(budget.remaining(Duration.ofMillis(250)));
      }
    }
  }

  private static void writeGatewayStatus(Path forwardLog, JsonNode state) throws Exception {
    writeObservation(forwardLog.resolveSibling(forwardLog.getFileName() + ".json"), state);
  }

  private static void writeObservation(Path evidence, JsonNode observation) throws Exception {
    Files.writeString(evidence, DiagnosticText.redact(observation).toPrettyString(),
        StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
  }

  private static final class GatewayStatus {
    private GatewayStatus() {}

    private static JsonNode gatewayStatus(
        KubernetesBusinessEnvironment.PublicOrder context, Path evidence) throws Exception {
      final var target = context.target();
      try (var forward = target.client().forward("pod/" + target.gatewayPod(), 8080, evidence)) {
        return context.admission().status(forward.port(), Duration.ofSeconds(15));
      }
    }
  }
}
