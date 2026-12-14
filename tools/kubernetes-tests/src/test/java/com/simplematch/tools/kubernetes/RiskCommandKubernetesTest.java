package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.contracts.risk.v2.AdmissionOutcomeStatus;
import com.simplematch.contracts.risk.v2.GetAdmissionOutcomeRequest;
import com.simplematch.contracts.risk.v2.OrderAdmissionServiceGrpc;
import com.simplematch.tools.riskmatchinge2e.RiskMatchingScenario;
import io.grpc.ManagedChannelBuilder;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("kubernetes-live")
class RiskCommandKubernetesTest {
  @Test
  void acceptedAdmissionAndKafkaRecordPreserveTheDurableOutboxBytesAndArtifactRoute()
      throws Exception {
    final var environment = new KubernetesBusinessEnvironment();
    environment.verify(
        run -> {
          assertFacts(environment.submitAndObserve());
          environment.verifyMissingRiskCredentialBlocksRestart();
        });
  }

  /** Exercises a real Risk rejection in the existing shared business lifecycle. */
  static void verifyRejectedAdmission(KubernetesBusinessEnvironment.PublicOrder context,
      KubernetesMatchingEvents events) throws Exception {
    final var target = context.target();
    final var postgres = new KubernetesPostgres(target);
    final var account = UUID.randomUUID();
    final var scenario = RiskMatchingScenario.create(context.input().artifact(),
        new RiskMatchingScenario.RunIdentity(target.run().runId() + "-rejected",
            context.settings().day(), account), Instant.now());
    final var request = scenario.request();
    final var variables = Map.of("account_id", account.toString(),
        "trading_day", context.settings().day().toString(),
        "command_id", request.getCommandId(),
        "order_id", request.getOrderId(),
        "venue_mic", request.getInstrument().getVenueMic(),
        "symbol", request.getInstrument().getSymbol(),
        "partition", Integer.toString(scenario.market().expectedPartition()),
        "artifact_sha", scenario.market().artifactContentSha256(),
        "route", scenario.market().routingAlgorithmVersion(),
        "now_ms", Long.toString(System.currentTimeMillis()));
    postgres.execute(
        """
        INSERT INTO account_service.account_limits
          (account_id, trading_day, currency, limit_total_notional, available_notional,
           updated_at_unix_ms)
        VALUES (:'account_id'::uuid, :'trading_day'::date, 'TWD', 0, 0, :now_ms);
        """, variables);
    final var before = events.positions().required("matchingCommands");
    try (var forward = target.client().forward("service/risk-service", 50052,
        target.run().evidence().resolve("risk-rejection-forward.log"))) {
      final var channel = ManagedChannelBuilder.forAddress("127.0.0.1", forward.port())
          .usePlaintext().build();
      try {
        final var stub = OrderAdmissionServiceGrpc.newBlockingStub(channel);
        final var reply = stub.withDeadlineAfter(10, TimeUnit.SECONDS).submitNewOrder(request);
        assertTrue(reply.hasRejected(), "Zero available notional must reject the order");
        final var rejected = reply.getRejected();
        assertEquals(request.getCommandId(), rejected.getCommandId());
        assertEquals(request.getOrderId(), rejected.getOrderId());
        assertEquals(request.getAccountId(), rejected.getAccountId());
        assertEquals(request.getInstrument(), rejected.getInstrument());
        final var outcome = stub.withDeadlineAfter(10, TimeUnit.SECONDS).getAdmissionOutcome(
            GetAdmissionOutcomeRequest.newBuilder().setCommandId(request.getCommandId()).build());
        assertEquals(AdmissionOutcomeStatus.ADMISSION_OUTCOME_STATUS_REJECTED, outcome.getStatus());
        assertEquals(request.getCommandId(), outcome.getCommandId());
        assertEquals(request.getOrderId(), outcome.getOrderId());
        assertEquals(request.getAccountId(), outcome.getAccountId());
        assertEquals("INSUFFICIENT_AVAILABLE_NOTIONAL", outcome.getReasonCode());
      } finally {
        channel.shutdownNow();
        assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS), "Risk channel did not close");
      }
    }
    final var durable = new ObjectMapper().readTree(postgres.execute(
        """
        SELECT json_build_object(
          'rejected', (SELECT count(*) FROM risk_service.admission_journal
            WHERE command_id = :'command_id'::uuid AND account_id = :'account_id'::uuid
              AND order_id = :'order_id'::uuid AND venue_mic = :'venue_mic'
              AND symbol = :'symbol' AND routing_partition = :partition
              AND trading_day = :'trading_day'::date AND artifact_content_sha256 = :'artifact_sha'
              AND artifact_trading_day = :'trading_day'::date AND routing_algorithm_version = :'route'
              AND state = 'REJECTED' AND reason_code = 'INSUFFICIENT_AVAILABLE_NOTIONAL'),
          'outbox', (SELECT count(*) FROM risk_service.outbox
            WHERE message_key = :'command_id' OR event_id = :'command_id'::uuid
              OR (aggregate_type = 'order_admission' AND aggregate_id = :'order_id')))::text;
        """, variables));
    assertEquals(1, durable.required("rejected").asInt(-1));
    assertEquals(0, durable.required("outbox").asInt(-1));
    assertEquals(before, events.positions().required("matchingCommands"),
        "A rejected Risk admission must not publish a Matching command");
  }

  static void assertFacts(RiskCommandProbe.Facts facts) {
    final var selected = facts.selected();
    final var admission = facts.admission();
    final var outbox = facts.outbox();
    assertAll(
        () -> assertEquals(facts.expected().path("runId"), selected.path("runId")),
        () -> assertEquals(facts.expected().path("tradingDay"), selected.path("tradingDay")),
        () ->
            assertEquals(
                facts.expected().path("artifactContentSha256"),
                selected.path("artifactContentSha256")),
        () -> assertEquals("ACCEPTED", facts.outcome().path("terminalStatus").asText()),
        () -> assertEquals("ACCEPTED", admission.path("state").asText()),
        () -> assertEquals(facts.request().path("commandId"), admission.path("commandId")),
        () -> assertEquals(facts.request().path("orderId"), admission.path("orderId")),
        () ->
            assertEquals(
                facts.expected().path("accountId").asText(), admission.path("accountId").asText()),
        () -> assertEquals(selected.path("expectedPartition"), admission.path("routingPartition")),
        () -> assertEquals(selected.path("tradingDay"), admission.path("artifactTradingDay")),
        () ->
            assertEquals(
                selected.path("artifactContentSha256"), admission.path("artifactContentSha256")),
        () ->
            assertEquals(
                selected.path("routingAlgorithmVersion"),
                admission.path("routingAlgorithmVersion")),
        () -> assertEquals("matching.commands", outbox.path("topic").asText()),
        () -> assertEquals(facts.request().path("commandId"), outbox.path("messageKey")),
        () -> assertEquals(selected.path("expectedPartition"), outbox.path("partition")),
        () ->
            assertEquals(
                "simplematch.matching.runtime.v1.MatchingCommand",
                outbox.path("payloadType").asText()),
        () -> assertFalse(outbox.path("payloadBase64").asText().isEmpty()),
        () -> assertEquals(outbox.path("payloadBase64"), facts.record().path("payloadBase64")));
  }
}
