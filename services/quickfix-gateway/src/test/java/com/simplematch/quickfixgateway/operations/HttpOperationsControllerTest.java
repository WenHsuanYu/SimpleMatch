package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.config.GatewayOperationsProperties;
import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

class HttpOperationsControllerTest {
  private static final Instant NOW = Instant.parse("2026-08-12T01:00:00Z");
  private static final String READ_TOKEN = "read-token";
  private static final String CONTROL_TOKEN = "control-token";

  @Test
  void rejectsMissingIncorrectOrWrongScopeOperatorToken() {
    final HttpOperationsController controller = controller();

    assertThatThrownBy(() -> controller.status(null))
        .isInstanceOf(ResponseStatusException.class)
        .hasMessageContaining("401 UNAUTHORIZED")
        .satisfies(
            error ->
                assertThat(((ResponseStatusException) error).getReason())
                    .isEqualTo("operator token is invalid"));
    assertThatThrownBy(() -> controller.status("wrong"))
        .isInstanceOf(ResponseStatusException.class)
        .hasMessageContaining("401 UNAUTHORIZED")
        .satisfies(
            error ->
                assertThat(((ResponseStatusException) error).getReason())
                    .isEqualTo("operator token is invalid"));
    assertThatThrownBy(() -> controller.status(CONTROL_TOKEN))
        .isInstanceOf(ResponseStatusException.class)
        .hasMessageContaining("401 UNAUTHORIZED");
    assertThatThrownBy(
            () ->
                controller.execute(
                    "interrupt-market",
                    new HttpOperationsController.OperatorCommandRequest("ops", "integrity"),
                    READ_TOKEN))
        .isInstanceOf(ResponseStatusException.class)
        .hasMessageContaining("401 UNAUTHORIZED");
  }

  @Test
  void exposesStatusAndFixedCommandsThroughTheAuthenticatedBoundary() {
    final HttpOperationsController controller = controller();

    assertThat(controller.status(READ_TOKEN).operation()).isEqualTo(GatewayOperation.STATUS);
    final OperationResult interrupted =
        controller.execute(
            "interrupt-market",
            new HttpOperationsController.OperatorCommandRequest("ops", "integrity"),
            CONTROL_TOKEN);

    assertThat(interrupted.operation()).isEqualTo(GatewayOperation.INTERRUPT_MARKET);
    assertThat(interrupted.accepted()).isTrue();
    assertThat(interrupted.gateState()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
  }

  @Test
  void acceptsOnlyTheFixedOperationVocabulary() {
    final HttpOperationsController controller = controller();

    assertThatThrownBy(
            () ->
                controller.execute(
                    "restart-process",
                    new HttpOperationsController.OperatorCommandRequest("ops", "test"),
                    CONTROL_TOKEN))
        .isInstanceOf(ResponseStatusException.class)
        .hasMessageContaining("400 BAD_REQUEST")
        .satisfies(
            error ->
                assertThat(((ResponseStatusException) error).getReason())
                    .isEqualTo("unsupported Gateway operation: restart-process"));
  }

  @Test
  void opensAfterHealthyJsonObservationsWithoutKafkaOrConsumerTradingIdentity() {
    final JsonMapper mapper = new JsonMapper();
    final ObjectNode document =
        mapper.valueToTree(TradingSystemStatusFixtures.readyObservation(NOW));
    ((ObjectNode) document.get("kafkaStatus")).remove("identity");
    document
        .get("criticalConsumers")
        .forEach(consumer -> ((ObjectNode) consumer).remove("identity"));
    final TradingSystemObservation observation =
        mapper.treeToValue(document, TradingSystemObservation.class);
    final HttpOperationsController controller = controller();

    for (int check = 0; check < 3; check++) {
      assertThat(controller.report(observation, CONTROL_TOKEN).readiness())
          .isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
    }
    assertThat(controller.execute(
        "open", new HttpOperationsController.OperatorCommandRequest("ops", "replayed"),
        CONTROL_TOKEN).accepted()).isFalse();
    for (int check = 1; check <= 3; check++) {
      final ObjectNode fresh = mapper.valueToTree(
          TradingSystemStatusFixtures.readyObservation(NOW.plusSeconds(check)));
      ((ObjectNode) fresh.get("kafkaStatus")).remove("identity");
      fresh.get("criticalConsumers")
          .forEach(consumer -> ((ObjectNode) consumer).remove("identity"));
      assertThat(controller.report(
          mapper.treeToValue(fresh, TradingSystemObservation.class), CONTROL_TOKEN).readiness())
          .isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
    }
    assertThat(controller.status(READ_TOKEN).gateState())
        .isEqualTo(AdmissionGate.State.PRE_OPEN);
    final OperationResult opened =
        controller.execute(
            "open",
            new HttpOperationsController.OperatorCommandRequest("ops", "ready"),
            CONTROL_TOKEN);

    assertThat(opened.accepted()).isTrue();
    assertThat(opened.gateState()).isEqualTo(AdmissionGate.State.OPEN);
    final ObjectNode serialized = mapper.valueToTree(observation);
    assertThat(serialized.get("kafkaStatus").has("identity")).isFalse();
    serialized
        .get("criticalConsumers")
        .forEach(consumer -> assertThat(consumer.has("identity")).isFalse());
    assertThat(serialized.get("riskStatus").has("identity")).isTrue();
    serialized
        .get("matchingFleet")
        .get("partitions")
        .forEach(partition -> assertThat(partition.has("identity")).isTrue());
  }

  private static HttpOperationsController controller() {
    final var policy =
        new OperationalPolicy(
            new OperationalPolicy.AdmissionThresholds(
                3, Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2)));
    final GatewayOperationalController domainController =
        new GatewayOperationalController(
            new GatewayAdmissionAutomation(
                new AdmissionGate(),
                policy,
                tradingSessionId -> {},
                Clock.fixed(NOW.plusSeconds(4), ZoneId.of("UTC"))),
            new TradingSystemStatusEvaluator(
                MatchingTopologyProfile.FIVE_PARTITIONS,
                Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2)),
            new TestAuditStore(),
            org.mockito.Mockito.mock(DurableIntentReplayService.class));
    final GatewayOperationsProperties properties =
        new GatewayOperationsProperties(
            new GatewayOperationsProperties.Admission(
                3, Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2)),
            new GatewayOperationsProperties.Monitor(true, 1000),
            new GatewayOperationsProperties.Http(true, READ_TOKEN, CONTROL_TOKEN));
    return new HttpOperationsController(
        new OperationalCommandHandler(domainController), domainController, properties);
  }

  private static final class TestAuditStore implements OperationAuditStore {
    private final List<OperationAudit> audits = new ArrayList<>();

    @Override
    public void append(OperationAudit audit) {
      audits.add(audit);
    }
  }
}
