package com.simplematch.quickfixgateway.operations.live;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.simplematch.config.delivery.CriticalConsumerOperationalStatus;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.config.GatewayLiveObservationProperties;
import com.simplematch.quickfixgateway.fix.GatewayAdmissionGate;
import com.simplematch.quickfixgateway.operations.CriticalConsumer;
import com.simplematch.quickfixgateway.operations.DeadlineTradingSystemObservationCollector;
import com.simplematch.quickfixgateway.operations.GatewayLiveObservationReporter;
import com.simplematch.quickfixgateway.operations.GatewayOperationalController;
import com.simplematch.quickfixgateway.operations.GatewayOperationalPolicy;
import com.simplematch.quickfixgateway.operations.KnownCriticalConsumerQuarantineException;
import com.simplematch.quickfixgateway.operations.TradingReadiness;
import com.simplematch.quickfixgateway.operations.TradingSystemObservation;
import com.simplematch.quickfixgateway.operations.TradingSystemStatus;
import com.simplematch.quickfixgateway.operations.TradingSystemStatusEvaluator;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class LiveTradingSystemObservationCollectorTest {
  private static final Instant NOW = Instant.parse("2026-10-05T01:00:00Z");
  private static final String CHECKSUM = "a".repeat(64);
  private static final String IMAGE = "sha256:" + "b".repeat(64);
  private final ObjectMapper mapper = new ObjectMapper();

  @Test
  void localFiveOwnerObservationAndAllCriticalProgressSetsPermitTrading() {
    final Fixture fixture = fixture(NOW, MatchingTopologyProfile.LOCAL_5_400);

    final TradingSystemObservation observation = fixture.collector().collect();

    assertThat(observation.matchingFleet().partitions()).hasSize(5);
    assertThat(observation.criticalConsumers())
        .allSatisfy(consumer -> assertThat(consumer.partitionProgress()).hasSize(5));
    assertThat(evaluate(observation, NOW, MatchingTopologyProfile.LOCAL_5_400).readiness())
        .isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
  }

  @Test
  void localUnexpectedCommittedPartitionFailsClosed() {
    final Fixture fixture = fixture(NOW, MatchingTopologyProfile.LOCAL_5_400);
    ((ObjectNode) fixture.documents().get("account"))
        .set("committedOffsets", mapper.valueToTree(Map.of(5, 0L)));

    assertThatThrownBy(() -> fixture.collector().collect())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("outside the LOCAL_5_400 topology");
  }

  @Test
  void completeHealthySourcesProduceAnOpenEligibleObservation() {
    final Fixture fixture = fixture(NOW);

    final TradingSystemObservation observation = fixture.collector().collect();

    assertThat(evaluate(observation, NOW).readiness())
        .isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
    assertThat(observation.matchingFleet().partitions()).hasSize(5);
    assertThat(observation.criticalConsumers()).hasSize(3);
  }

  @Test
  void idleMatchingUsesDurableCommitAfterItsCommitCandidateClears() {
    final Fixture fixture = fixture(NOW);
    final ObjectNode matching = (ObjectNode) fixture.documents().get("matching-0");
    matching.putNull("next_commit_offset");
    matching.put("highest_contiguous_completed_offset", 1);
    fixture.commandEndOffsets().put(0, 2L);
    fixture.matchingCommits().put(0, 2L);

    final TradingSystemObservation observation = fixture.collector().collect();

    assertThat(observation.matchingFleet().partitions().getFirst().committedOffset()).isEqualTo(2);
    assertThat(evaluate(observation, NOW).readiness()).isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
  }

  @Test
  void pendingCommitCandidateCannotReplaceTheDurableMatchingCommit() {
    final Fixture fixture = fixture(NOW);
    ((ObjectNode) fixture.documents().get("matching-0")).put("next_commit_offset", 9);
    fixture.commandEndOffsets().put(0, 9L);
    fixture.matchingCommits().put(0, 2L);

    final TradingSystemObservation observation = fixture.collector().collect();

    assertThat(observation.matchingFleet().partitions().getFirst().committedOffset()).isEqualTo(2);
    assertThat(evaluate(observation, NOW).readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
  }

  @Test
  void missingMatchingCommitForNonEmptyCommandLogFailsClosed() {
    final Fixture fixture = fixture(NOW);
    fixture.commandEndOffsets().put(0, 2L);
    fixture.matchingCommits().remove(0);

    assertThatThrownBy(() -> fixture.collector().collect())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Kafka committed offset is missing for nonempty partition");
  }

  @Test
  void staleSourceFactsRequirePause() {
    final Fixture fixture = fixture(NOW.minusSeconds(6));

    assertThat(evaluate(fixture.collector().collect(), NOW).readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
  }

  @Test
  void missingPartitionDocumentFailsClosedWithoutPartialObservation() {
    final Fixture fixture = fixture(NOW);
    fixture.documents().remove("matching-3");

    assertThatThrownBy(() -> fixture.collector().collect())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("missing document");
  }

  @Test
  void duplicateMatchingOwnerInterruptsTheMarket() {
    final Fixture fixture = fixture(NOW);
    fixture.documents().put("matching-1", matchingStatus(1, "owner-0", true, NOW));

    assertThat(evaluate(fixture.collector().collect(), NOW).readiness())
        .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
  }

  @Test
  void incompleteMatchingRecoveryRequiresPause() {
    final Fixture fixture = fixture(NOW);
    fixture.documents().put("matching-4", matchingStatus(4, "owner-4", false, NOW));

    assertThat(evaluate(fixture.collector().collect(), NOW).readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
  }

  @Test
  void malformedRiskIdentityFailsClosed() {
    final Fixture fixture = fixture(NOW);
    fixture.documents().put("risk", mapper.createObjectNode().put("observedAt", NOW.toString()));

    assertThatThrownBy(() -> fixture.collector().collect())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("identity");
  }

  @Test
  void durableQuarantineInterruptsWithoutWaitingForAnUnavailableBacklogScan() {
    final Fixture fixture = fixture(NOW);
    ((ObjectNode) fixture.documents().get("account")).put("quarantined", true);
    doThrow(new IllegalStateException("Kafka backlog scan unavailable"))
        .when(fixture.visibleReader()).visibleEnds(anyMap());

    assertThatThrownBy(() -> fixture.collector().collect())
        .isInstanceOf(KnownCriticalConsumerQuarantineException.class)
        .hasMessageContaining("ACCOUNT");
    verifyNoInteractions(fixture.visibleReader());
  }

  @Test
  void knownQuarantineInterruptsOpenGatewayEvenWhenRiskObservationFails() {
    final Fixture fixture = fixture(NOW);
    final var gate = new GatewayAdmissionGate();
    final List<String> closedSessions = new ArrayList<>();
    final var controller = controller(gate, closedSessions::add);
    for (int index = 0; index < 3; index++) {
      controller.report(fixture.collector().collect());
    }
    assertThat(controller.open("operator", "initial open").accepted()).isTrue();

    ((ObjectNode) fixture.documents().get("account")).put("quarantined", true);
    fixture.documents().remove("risk");
    new GatewayLiveObservationReporter(
        fixture.collector(), controller,
        () -> java.util.Optional.of(
            StatusDocumentDecoder.riskStatus(fixture.documents().get("risk")))).report();

    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
    assertThat(controller.open("operator", "stale observation").accepted()).isFalse();
    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    controller.closeDay("operator", "close after quarantine");
    assertThat(closedSessions).containsExactly("2026-10-05-regular");
  }

  @Test
  void coldStartQuarantinePreservesIndependentRiskSessionClose() {
    final Fixture fixture = fixture(NOW);
    ((ObjectNode) fixture.documents().get("account")).put("quarantined", true);
    final var gate = new GatewayAdmissionGate();
    final List<String> closedSessions = new ArrayList<>();
    final var controller = controller(gate, closedSessions::add);

    new GatewayLiveObservationReporter(
        fixture.collector(), controller,
        () -> java.util.Optional.of(
            StatusDocumentDecoder.riskStatus(fixture.documents().get("risk")))).report();

    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
    controller.closeDay("operator", "cold-start quarantine");
    assertThat(closedSessions).containsExactly("2026-10-05-regular");
  }

  @Test
  void coldStartQuarantineRejectsStaleOrFutureRiskCloseIdentity() {
    for (Instant invalidTime : List.of(NOW.minusSeconds(60), NOW.plusSeconds(60))) {
      final Fixture fixture = fixture(NOW);
      ((ObjectNode) fixture.documents().get("account")).put("quarantined", true);
      ((ObjectNode) fixture.documents().get("risk")).put("observedAt", invalidTime.toString());
      final var gate = new GatewayAdmissionGate();
      final List<String> closedSessions = new ArrayList<>();
      final var controller = controller(gate, closedSessions::add);

      new GatewayLiveObservationReporter(
          fixture.collector(), controller,
          () -> java.util.Optional.of(
              StatusDocumentDecoder.riskStatus(fixture.documents().get("risk")))).report();

      assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
      controller.closeDay("operator", "invalid Risk close identity");
      assertThat(closedSessions).isEmpty();
    }
  }

  @Test
  @Timeout(12)
  void knownQuarantinePreemptsStalledPeerBeforeWholeObservationDeadline()
      throws InterruptedException {
    final var entered = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      final Fixture fixture = fixture(
          NOW, MatchingTopologyProfile.LOCAL_5_400, executor, endpoint -> {
            if (!"persistence".equals(endpoint)) {
              return;
            }
            entered.countDown();
            try {
              if (!release.await(6, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Stalled peer was not released");
              }
            } catch (InterruptedException failure) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException("Stalled peer interrupted", failure);
            }
          });
      ((ObjectNode) fixture.documents().get("account")).put("quarantined", true);
      final var deadline = new DeadlineTradingSystemObservationCollector(
          fixture.collector(), executor, Duration.ofSeconds(2));
      try {
        assertThatThrownBy(deadline::collect)
            .isInstanceOf(KnownCriticalConsumerQuarantineException.class)
            .hasMessageContaining("ACCOUNT");
        assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
      } finally {
        release.countDown();
      }
    }
  }

  @Test
  void knownQuarantineIsNotHiddenByAnotherCriticalConsumerFailure() {
    final Fixture fixture = fixture(NOW);
    ((ObjectNode) fixture.documents().get("account")).put("quarantined", true);
    fixture.documents().remove("persistence");

    assertThatThrownBy(() -> fixture.collector().collect())
        .isInstanceOf(KnownCriticalConsumerQuarantineException.class)
        .hasMessageContaining("ACCOUNT");
    verifyNoInteractions(fixture.visibleReader());
  }

  @Test
  void unavailableAssignmentPausesWithoutHidingDurableQuarantine() {
    final Fixture fixture = fixture(NOW);
    final var account = (ObjectNode) fixture.documents().get("account");
    account.putNull("sourceTopicId");
    assertThat(evaluate(fixture.collector().collect(), NOW).readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);

    account.put("quarantined", true);
    assertThatThrownBy(() -> fixture.collector().collect())
        .isInstanceOf(KnownCriticalConsumerQuarantineException.class)
        .hasMessageContaining("ACCOUNT");
  }

  @Test
  void missingCriticalConsumerProgressFailsClosed() {
    final Fixture fixture = fixture(NOW);
    fixture.eventEndOffsets().put(0, 1L);

    assertThat(evaluate(fixture.collector().collect(), NOW).readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
  }

  @Test
  void physicalEndCannotReplaceDurablePostgresProgress() {
    final Fixture fixture = fixture(NOW);
    final ObjectNode account = (ObjectNode) fixture.documents().get("account");
    ((ObjectNode) account.get("committedOffsets")).remove("0");
    fixture.eventEndOffsets().put(0, 1L);

    final TradingSystemObservation observation = fixture.collector().collect();
    assertThat(observation.criticalConsumers().stream()
            .filter(status -> status.component() == CriticalConsumer.ACCOUNT)
            .findFirst().orElseThrow().partitionProgress()).isEmpty();
    assertThat(evaluate(observation, NOW).readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
  }

  private static GatewayOperationalController controller(
      GatewayAdmissionGate gate, Consumer<String> closeSession) {
    return new GatewayOperationalController(
        gate,
        new TradingSystemStatusEvaluator(
            MatchingTopologyProfile.LOCAL_5_400,
            Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2)),
        new GatewayOperationalPolicy(
            3, Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2),
            ZoneOffset.UTC, LocalTime.NOON, false),
        audit -> {}, closeSession::accept, Clock.fixed(NOW, ZoneOffset.UTC));
  }

  private Fixture fixture(Instant observedAt) {
    return fixture(observedAt, MatchingTopologyProfile.LOCAL_5_400);
  }

  private Fixture fixture(Instant observedAt, MatchingTopologyProfile profile) {
    return fixture(observedAt, profile, Runnable::run, endpoint -> {});
  }

  private Fixture fixture(Instant observedAt, MatchingTopologyProfile profile,
      Executor executor, Consumer<String> beforeRead) {
    final Map<String, JsonNode> documents = new HashMap<>();
    documents.put("risk", riskStatus(observedAt));
    documents.put("account", consumerStatus(observedAt, profile));
    documents.put("persistence", consumerStatus(observedAt, profile));
    documents.put("quickfix", consumerStatus(observedAt, profile));
    for (int partition = 0; partition < profile.partitionCount(); partition++) {
      documents.put(
          "matching-" + partition,
          matchingStatus(partition, "owner-" + partition, true, observedAt));
    }
    final StatusDocumentClient documentClient =
        endpoint -> {
          beforeRead.accept(endpoint);
          final JsonNode document = documents.get(endpoint);
          if (document == null) {
            throw new IllegalStateException("missing document: " + endpoint);
          }
          return document;
        };
    final GatewayLiveObservationProperties.Endpoints endpoints =
        new GatewayLiveObservationProperties.Endpoints(
            "risk", "matching-%d", "account", "persistence");
    final Map<Integer, Long> offsets = zeroOffsets(profile);
    final Map<Integer, Long> commandEndOffsets = new HashMap<>(offsets);
    final Map<Integer, Long> matchingCommits = new HashMap<>(offsets);
    final Map<Integer, Long> eventEndOffsets = new HashMap<>(offsets);
    final var visibleReader = mock(KafkaCommittedVisibleBacklogReader.class);
    when(visibleReader.visibleEnds(anyMap())).thenAnswer(invocation -> {
      final Map<CriticalConsumer, CriticalConsumerOperationalStatus> sources =
          invocation.getArgument(0);
      final EnumMap<CriticalConsumer, Map<Integer, Long>> visible =
          new EnumMap<>(CriticalConsumer.class);
      sources.forEach((component, source) -> {
        final Map<Integer, Long> ends = new HashMap<>();
        for (int partition = 0; partition < profile.partitionCount(); partition++) {
          ends.put(partition, Math.max(source.committedOffsets().getOrDefault(partition, 0L),
              eventEndOffsets.get(partition)));
        }
        visible.put(component, Map.copyOf(ends));
      });
      return visible;
    });
    final GatewayLiveStatusClient statusClient =
        new GatewayLiveStatusClient(
            documentClient,
            endpoints,
            () ->
                new CriticalConsumerOperationalStatus(
                    false, zeroOffsets(profile), Map.of(), observedAt, "source-topic-id"),
            executor,
            profile,
            visibleReader);
    return new Fixture(
        documents,
        commandEndOffsets,
        matchingCommits,
        eventEndOffsets,
        visibleReader,
        new LiveTradingSystemObservationCollector(
            statusClient,
            () -> new KafkaAdmissionSnapshot(
                profile.partitionCount(), profile.partitionCount(),
                commandEndOffsets, matchingCommits, observedAt),
            executor));
  }

  private ObjectNode riskStatus(Instant observedAt) {
    final ObjectNode identity = mapper.createObjectNode();
    identity.put("tradingSessionId", "2026-10-05-regular");
    identity.put("artifactId", "market-reference-2026-10-05");
    identity.put("artifactContentSha256", CHECKSUM);
    identity.put("commandSchemaVersion", 1);
    identity.put("eventSchemaVersion", 1);
    identity.put("matchingAlgorithmVersion", "stable-least-loaded-v1");
    identity.put("matchingImageIdentity", IMAGE);
    final ObjectNode root = mapper.createObjectNode();
    root.set("identity", identity);
    root.put("observedAt", observedAt.toString());
    return root;
  }

  private ObjectNode matchingStatus(
      int partition, String owner, boolean recovered, Instant observedAt) {
    final ObjectNode artifact = mapper.createObjectNode();
    artifact.put("id", "market-reference-2026-10-05");
    artifact.put("content_sha256", CHECKSUM);
    final ObjectNode identity = mapper.createObjectNode();
    identity.put("trading_session_id", "2026-10-05-regular");
    identity.set("artifact", artifact);
    identity.put("command_schema_version", 1);
    identity.put("event_schema_version", 1);
    identity.put("matching_algorithm_version", "stable-least-loaded-v1");
    identity.put("matching_image_identity", IMAGE);
    final ObjectNode admission = mapper.createObjectNode();
    admission.put("partition_id", partition);
    admission.put("owner_id", owner);
    admission.set("identity", identity);
    admission.put("ownership_permitted", true);
    admission.put("recovery_complete", recovered);
    final ObjectNode root = mapper.createObjectNode();
    root.put("schema_version", 1);
    root.put("updated_at_epoch_ms", observedAt.toEpochMilli());
    root.put("runtime_state", recovered ? "READY" : "RUNNING");
    root.put("partition_state", recovered ? "OPEN" : "AWAITING_OPEN");
    root.put("next_commit_offset", 0);
    root.set("admission", admission);
    return root;
  }

  private ObjectNode consumerStatus(Instant observedAt, MatchingTopologyProfile profile) {
    final ObjectNode root = mapper.createObjectNode();
    root.put("quarantined", false);
    root.set("committedOffsets", mapper.valueToTree(zeroOffsets(profile)));
    root.set("oldestUnprocessedAgeMillis", mapper.createObjectNode());
    root.put("observedAt", observedAt.toString());
    root.put("sourceTopicId", "source-topic-id");
    return root;
  }

  private static Map<Integer, Long> zeroOffsets(MatchingTopologyProfile profile) {
    final Map<Integer, Long> offsets = new HashMap<>();
    for (int partition = 0; partition < profile.partitionCount(); partition++) {
      offsets.put(partition, 0L);
    }
    return Map.copyOf(offsets);
  }

  private static TradingSystemStatus evaluate(
      TradingSystemObservation observation, Instant now) {
    return evaluate(observation, now, MatchingTopologyProfile.LOCAL_5_400);
  }

  private static TradingSystemStatus evaluate(
      TradingSystemObservation observation, Instant now, MatchingTopologyProfile profile) {
    return new TradingSystemStatusEvaluator(
            profile, Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2))
        .evaluate(observation, now);
  }

  private record Fixture(
      Map<String, JsonNode> documents,
      Map<Integer, Long> commandEndOffsets,
      Map<Integer, Long> matchingCommits,
      Map<Integer, Long> eventEndOffsets,
      KafkaCommittedVisibleBacklogReader visibleReader,
      LiveTradingSystemObservationCollector collector) {}
}
