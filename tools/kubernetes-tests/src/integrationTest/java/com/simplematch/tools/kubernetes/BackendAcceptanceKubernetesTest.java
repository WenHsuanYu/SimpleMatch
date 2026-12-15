package com.simplematch.tools.kubernetes;

import static com.simplematch.tools.kubernetes.KubernetesFixFixture.clientEnvironment;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.ArtifactInstrument;
import com.simplematch.marketreference.InstrumentEligibility;
import com.simplematch.marketreference.RoutingAssignment;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission;
import com.simplematch.quickfixgateway.fix.PreparedFixSubmission.FixReceipt;
import com.simplematch.tools.kubernetes.KubernetesFixFixture.Order;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.opentest4j.MultipleFailuresError;

/** Verifies public FIX delivery, Matching recovery, and Market Data in one owned run. */
@Tag("kubernetes-live")
class BackendAcceptanceKubernetesTest {
  private final ObjectMapper json = new ObjectMapper();
  @TempDir Path privateFiles;

  @Test
  void verifiesBackendBusinessAndRecoveryContracts() throws Exception {
    final UUID account = UUID.randomUUID();
    final UUID seller = UUID.randomUUID();
    final UUID stressAccount = UUID.randomUUID();
    try (var credentials =
        KubernetesFixCredentials.create(privateFiles.resolve("fix"), account, seller,
            stressAccount)) {
      final var environment = new KubernetesBusinessEnvironment(credentials, account, seller);
      final Instant started = Instant.now();
      environment.verify(
          run -> {
            try (credentials) {
              environment.verifyRiskCredentialDenialAndRestore();
              environment.verifyInitialMatchingFleet();
              final var context = environment.publicOrder();
              final var initialFleet = context.target().client().read("get", "pod,lease,pvc",
                  "-o", "json");
              verify(context, credentials, account, seller, stressAccount, initialFleet, started);
            }
          });
    }
  }

  private void verify(
      KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials,
      UUID account,
      UUID seller,
      UUID stressAccount,
      JsonNode initialFleet, Instant started)
      throws Exception {
    final var target = context.target();
    final var postgres = new KubernetesPostgres(target);
    final var order = order(context, account);
    verifyInitialSource(context);
    final Path fix = Files.createDirectory(target.run().evidence().resolve("fix"));
    KubernetesFiveOwnerStress.verify(context, credentials, stressAccount,
        order.instrument().instrument(), fix.resolve("client-state"), initialFleet);
    UUID sourceOrderId = null;
    final var variables =
        Map.of(
            "account_id",
            account.toString(),
            "trading_day",
            context.settings().day().toString(),
            "cl_ord_id",
            order.clOrdId(),
            "now_ms",
            Long.toString(System.currentTimeMillis()),
            "exec_type",
            "0");
    postgres.execute(resource("/risk-command/account-buy.sql"), variables);
    final KubernetesQueryBusinessRead business;
    final KubernetesQueryExecution execution;
    final KubernetesQueryActiveProcessing active;
    try (var events = new KubernetesMatchingEvents(context)) {
      context.admission().open(target, "gateway-initial");
      RiskCommandKubernetesTest.verifyRejectedAdmission(context, events);
      try (var forward =
              target
                  .client()
                  .forward("pod/" + target.gatewayPod(), 5001, fix.resolve("forward.log"))) {
        final var environment = clientEnvironment(fix, credentials, order, forward.port());
        final var client = new PreparedFixSubmission(environment);
        try (var session = client.openSession(90)) {
          final var receipt = session.submit(90);
          assertEquals('A', receipt.execType());
          assertFixOrderIdentity(order, receipt);
          final var admission =
              postgres.await(
                  legacy(context, "resting-buy-admission.sql"),
                  variables,
                  value -> "ACCEPTED".equals(value.path("state").asText()),
                  Duration.ofSeconds(90));
          final var delivery =
              postgres.await(
                  resource("/backend-acceptance/gateway-delivery.sql"),
                  variables,
                  value -> "SENT".equals(value.path("status").asText()),
                  Duration.ofSeconds(90));
          final var durableVariables = new HashMap<>(variables);
          durableVariables.put("order_id", admission.path("orderId").asText());
          durableVariables.put("event_id", delivery.path("eventId").asText());
          final var durable =
              postgres.await(
                  legacy(context, "resting-buy-durable-state.sql"),
                  durableVariables,
                  value ->
                      value.path("events").path("accountCount").asInt() > 0
                          && value.path("events").path("persistenceCount").asInt() > 0,
                  Duration.ofSeconds(90));
          final var completed = session.awaitDelivery(delivery.required("execId").asText(), 90);
          final var baseline = new KubernetesOrderFacts(admission, delivery, durable, completed);
          sourceOrderId = UUID.fromString(admission.path("orderId").asText());
          assertFacts(context, order, baseline, 1);
          // The existing Admin session pins both Matching topic generations.
          events.positions();
          long matchingInputOffset;
          try (var recovered =
              new KubernetesGatewayRecovery(context, fix).replace(forward, session, completed)) {
            final var afterAdmission =
                json.readTree(
                    postgres.execute(legacy(context, "resting-buy-admission.sql"), variables));
            final var afterDurable =
                json.readTree(
                    postgres.execute(
                        legacy(context, "resting-buy-durable-state.sql"), durableVariables));
            final var afterDelivery =
                json.readTree(
                    postgres.execute(
                        resource("/backend-acceptance/gateway-delivery.sql"), variables));
            assertEquals(
                baseline.admission(),
                afterAdmission,
                "The Gateway restart must preserve the original admission");
            assertEquals(
                baseline.delivery(),
                afterDelivery,
                "The Gateway restart must preserve the original delivery intent");
            assertEquals(
                baseline.durable(),
                afterDurable,
                "The Gateway restart must not change durable state or revisions");
            matchingInputOffset =
                new KubernetesMatchingRecovery(context)
                    .verify(events, admission, delivery, durableVariables, session);
            session.close();
          }
          new KubernetesMatchingCrash(context)
              .verify(order.route().partitionId(), matchingInputOffset);
          events.positions();
          new KubernetesConsumerRestart(context).verify();
        }
      }
      business =
          new KubernetesQueryBusinessRead(
              context,
              account,
              java.util.Objects.requireNonNull(sourceOrderId),
              order.instrument().instrument().venueMic(),
              order.instrument().instrument().symbol());
      execution =
          new KubernetesQueryExecution(context, credentials, events, order, seller);
      execution.verify();
      active =
          new KubernetesQueryActiveProcessing(context, credentials, events, order, seller);
      active.verify();
    }
    // Keep each bounded observer lifetime separate while reusing the deployed business system.
    final var diagnosticFailures = new ArrayList<Throwable>();
    final var metricBaseline = KubernetesMetricsQualification.countersBefore(target,
        target.run().evidence(), diagnosticFailures);
    KubernetesUnifiedIsolation.verify(context, credentials, order, seller,
        Files.createDirectory(target.run().evidence().resolve("unified-isolation")));
    new KubernetesUnifiedMarketData(context)
        .verify(order.instrument().instrument().venueMic(),
            order.instrument().instrument().symbol());
    KubernetesMetricsQualification.verify(target, target.run().evidence(),
        metricBaseline, diagnosticFailures);
    KubernetesTraceQualification.verify(target, target.run().evidence(), started,
        diagnosticFailures);
    KubernetesTelemetryWitness.verify(context, credentials, order, stressAccount,
        diagnosticFailures);
    try (var events = new KubernetesMatchingEvents(context, "critical-observer-final")) {
      // The delayed BUY must not preempt the real R18 BUY/SELL cross on the same book.
      final var delayedAdmission = verifyDelayedOrder(context, credentials, order, events);
      new KubernetesTradingClose(context, events)
          .verify(delayedAdmission, execution.utilizedNotional());
      business.settledBaseline();
      execution.settledBaseline();
      new KubernetesQueryReplay(context, events).verify(business, execution);
      new KubernetesQueryPolicyReplacement(context).verify(account, seller,
          java.util.Objects.requireNonNull(sourceOrderId),
          order.instrument().instrument().venueMic(),
          order.instrument().instrument().symbol());
    }
    KubernetesTelemetryWitness.observeAbsence(target, diagnosticFailures);
    if (!diagnosticFailures.isEmpty()) {
      throw new MultipleFailuresError(
          "Diagnostic qualification failed; business assertions completed",
          diagnosticFailures);
    }
  }

  private static void verifyInitialSource(KubernetesBusinessEnvironment.PublicOrder context)
      throws Exception {
    final var reference = context.input().artifact();
    try (var events = new KubernetesMatchingEvents(context, "critical-observer-initial")) {
      final var barriers = events.initialOpenBarriers();
      KubernetesInitialOpenBarrierProof.requirePhysicalInitialBoundary(barriers,
          new KubernetesInitialOpenBarrierProof.ApprovedSource(context.settings().day().toString(),
              reference.identity().contentSha256(),
              reference.artifact().metadata().routingAlgorithmVersion()));
      final var session = context.target().client()
          .read("get", "configmap", "matching-session-config", "-o", "json");
      final String image = session.at("/data/matching_image_digest").asText();
      for (var barrier : barriers.path("records")) {
        assertEquals(image, barrier.path("matchingImageDigest").asText());
      }
      // These are read-committed boundaries, not physical log-end offsets.
      final var positions = events.positions();
      for (int partition = 0; partition < 5; partition++) {
        final var command = positions.at("/matchingCommands/partitions/" + partition);
        final var event = positions.at("/matchingEvents/partitions/" + partition);
        assertEquals(partition, command.path("partition").asInt(-1));
        assertEquals(partition, event.path("partition").asInt(-1));
        assertEquals(1L, command.path("offset").asLong(-1));
        assertEquals(0L, event.path("offset").asLong(-1));
      }
    }
  }

  private void assertFacts(
      KubernetesBusinessEnvironment.PublicOrder context,
      Order order,
      KubernetesOrderFacts facts,
      int expectedOrders) {
    final var admission = facts.admission();
    final var delivery = facts.delivery();
    final var durable = facts.durable();
    final var completed = facts.completed();
    final var projection = durable.path("persistence");
    final var reservation = durable.path("account");
    final var events = durable.path("events");
    assertFixOrderIdentity(order, completed);
    assertEquals(1, admission.path("count").asInt());
    assertEquals(1, admission.path("outboxCount").asInt());
    assertEquals(order.account().toString(), admission.path("accountId").asText());
    assertEquals(order.route().partitionId(), admission.path("routingPartition").asInt());
    assertEquals(
        context.input().artifact().identity().contentSha256(),
        admission.path("artifactContentSha256").asText());
    assertEquals(1, delivery.path("count").asInt());
    assertEquals(admission.path("orderId"), delivery.path("orderId"));
    assertEquals(delivery.required("execId").asText(), completed.execId());
    assertEquals('0', completed.execType());
    assertEquals("RESTING", projection.path("status").asText());
    assertEquals(expectedOrders, projection.path("projectionCount").asInt());
    assertEquals(0, projection.path("fillCount").asInt());
    assertEquals(order.rule().boardLotShares(), projection.path("leavesQuantityShares").asLong());
    assertEquals(delivery.path("eventId"), projection.path("lastEventId"));
    assertEquals(admission.path("orderId"), projection.path("orderId"));
    assertEquals(expectedOrders, reservation.path("reservationCount").asInt());
    assertEquals(admission.path("orderId"), reservation.path("orderId"));
    assertEquals(admission.path("reservationId"), reservation.path("reservationId"));
    assertEquals("RESERVATION_STATUS_ACCEPTED", reservation.path("status").asText());
    final var notional =
        BigDecimal.valueOf(order.instrument().referencePriceUnits(), 4)
            .multiply(BigDecimal.valueOf(order.rule().boardLotShares()));
    assertEquals(
        0, notional.compareTo(new BigDecimal(reservation.path("reservedNotional").asText())));
    assertEquals(
        0, notional.compareTo(new BigDecimal(reservation.path("limitReservedNotional").asText())));
    for (String owner : java.util.List.of("persistence", "account", "quickfix")) {
      assertEquals(1, events.path(owner + "Count").asInt());
    }
    assertFalse(events.path("persistencePayloadSha256").asText().isBlank());
    assertEquals(events.path("persistencePayloadSha256"), events.path("accountPayloadSha256"));
    assertEquals(events.path("persistencePayloadSha256"), events.path("quickfixPayloadSha256"));
    assertEquals(0, events.path("quarantineCount").asInt());
  }

  private static void assertFixOrderIdentity(Order order, FixReceipt report) {
    // FIX tag 37 is Gateway's durable WAL identity; Risk uses a distinct UUID.
    assertEquals("O-" + order.clOrdId(), report.orderId());
    assertEquals(order.clOrdId(), report.clOrdId());
  }

  private JsonNode verifyDelayedOrder(
      KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesFixCredentials credentials,
      Order original,
      KubernetesMatchingEvents events)
      throws Exception {
    final var target = context.target();
    final var order =
        new Order(
            original.account(),
            "OUT-" + target.run().runId(),
            original.instrument(),
            original.rule(),
            original.route());
    final Path fix = Files.createDirectory(target.run().evidence().resolve("fix-outage"));
    final var variables =
        Map.of(
            "account_id",
            order.account().toString(),
            "trading_day",
            context.settings().day().toString(),
            "cl_ord_id",
            order.clOrdId(),
            "exec_type",
            "0");
    try (var faults = new KubernetesCriticalDelivery(context, events, variables);
        var forward =
            target
                .client()
                .forward("pod/" + target.gatewayPod(), 5001, fix.resolve("forward.log"))) {
      final var environment =
          new HashMap<>(clientEnvironment(fix, credentials, order, forward.port()));
      environment.put(
          "SIMPLEMATCH_RETAINED_FIX_STATE_DIR",
          target.run().evidence().resolve("fix/client-state").toString());
      final var client = new PreparedFixSubmission(environment);
      try (var session = client.openSession(90)) {
        faults.prepare();
        context.admission().open(target, "outage-ready");
        assertEquals('A', session.submit(90).execType());
        final var facts = faults.recover(session, fix);
        // The original canceled order and R18 filled BUY are both durable before this order.
        assertFacts(context, order, facts, 3);
        session.close();
        context.admission().open(target, "outage-recovered");
        return facts.admission();
      }
    }
  }

  static Order order(KubernetesBusinessEnvironment.PublicOrder context, UUID account) {
    final var artifact = context.input().artifact().artifact();
    final int lastPartition = KubernetesExpectedTopology.from(context).partitionCount() - 1;
    final var eligibleRoutes = artifact.routingPolicy().assignments().stream()
        .filter(route -> route.partitionId() == lastPartition)
        .map(RoutingAssignment::instrument).collect(Collectors.toSet());
    final var instrument =
        artifact.marketSnapshot().instruments().stream()
            .filter(value -> "XTAI".equals(value.instrument().venueMic()))
            .filter(value -> value.eligibility() == InstrumentEligibility.ELIGIBLE)
            .filter(value -> value.referencePriceUnits() != null)
            .filter(value -> eligibleRoutes.contains(value.instrument()))
            .min(Comparator.comparing(ArtifactInstrument::instrument))
            .orElseThrow();
    final var rule =
        artifact.marketRules().rules().stream()
            .filter(value -> value.ruleId().equals(instrument.marketRuleId()))
            .findFirst()
            .orElseThrow();
    final var route =
        artifact.routingPolicy().assignments().stream()
            .filter(value -> value.instrument().equals(instrument.instrument()))
            .findFirst()
            .orElseThrow();
    return new Order(account, "P3-" + context.target().run().runId(), instrument, rule, route);
  }

  private static String legacy(KubernetesBusinessEnvironment.PublicOrder context, String name)
      throws Exception {
    return Files.readString(
        context
            .settings()
            .root()
            .resolve("scripts/end-to-end/critical-consumers/sql")
            .resolve(name));
  }

  private static String resource(String name) throws Exception {
    try (var input =
        java.util.Objects.requireNonNull(
            BackendAcceptanceKubernetesTest.class.getResourceAsStream(name),
            "missing scenario SQL")) {
      return new String(input.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

}
