package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class GatewayOperationalControllerTest {
  private static final Instant START = Instant.parse("2026-08-11T01:00:00Z");

  @Nested
  class ExplicitOpenAndAuditAtomicity {
    private AdjustableClock clock;
    private AdmissionGate gate;
    private DurableIntentReplayService recovery;
    private TestAuditStore auditStore;

    @BeforeEach
    void setUp() {
      clock = new AdjustableClock(START);
      gate = new AdmissionGate();
      recovery = mock(DurableIntentReplayService.class);
      auditStore = new TestAuditStore();
    }

    @Test
    void reconcilesBeforeAuditAndResumesOnlyAfterPermission() {
      final var controller = controller(automation(gate, id -> {}, clock), auditStore, recovery);
      reportThreeFreshReady(controller, clock);
      when(recovery.prepareOpen())
          .thenAnswer(
              invocation -> {
                assertThat(gate.state()).isEqualTo(AdmissionGate.State.PRE_OPEN);
                assertThat(auditStore.entries())
                    .noneMatch(audit -> audit.command().operation() == GatewayOperation.OPEN);
                return List.of();
              });
      assertThat(controller.open("operator", "verified recovery").accepted()).isTrue();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      assertThat(auditStore.entries())
          .filteredOn(
              audit ->
                  audit.command().operation() == GatewayOperation.OPEN
                      && audit.decision().outcome() == OperationOutcome.ACCEPTED)
          .extracting(audit -> audit.decision().gateState())
          .containsExactly(AdmissionGate.State.PRE_OPEN, AdmissionGate.State.OPEN);
      assertThat(controller.open("operator", "duplicate open").accepted()).isFalse();
      verify(recovery).prepareOpen();
      verify(recovery).resumeAfterOpen(List.of(), gate);
      verifyNoMoreInteractions(recovery);
    }

    @Test
    void cannotPublishExpiredReadinessAfterAudit() {
      final AdjustableClock scenarioClock = new AdjustableClock(START);
      when(recovery.prepareOpen()).thenReturn(List.of());
      final var controller =
          controller(
              automation(gate, id -> {}, scenarioClock),
              audit -> {
                auditStore.append(audit);
                if (audit.command().operation() == GatewayOperation.OPEN
                    && audit.decision().outcome() == OperationOutcome.ACCEPTED) {
                  scenarioClock.advance(Duration.ofSeconds(6));
                }
              },
              recovery);
      reportThreeFreshReady(controller, scenarioClock);
      assertThat(controller.open("operator", "slow audit").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.PRE_OPEN);
      assertThat(auditStore.entries())
          .noneMatch(
              audit ->
                  audit.command().operation() == GatewayOperation.OPEN
                      && audit.decision().gateState() == AdmissionGate.State.OPEN);
      verify(recovery).prepareOpen();
      verifyNoMoreInteractions(recovery);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedOpenAuditCannotGrantPermissionOrResumeRecovery(boolean afterPublication) {
      when(recovery.prepareOpen()).thenReturn(List.of());
      final var controller =
          controller(
              automation(gate, id -> {}, clock),
              audit -> {
                if (audit.command().operation() == GatewayOperation.OPEN
                    && (audit.decision().gateState() == AdmissionGate.State.OPEN)
                        == afterPublication) {
                  assertThat(gate.state()).isEqualTo(audit.decision().gateState());
                  throw new IllegalStateException("audit unavailable");
                }
              },
              recovery);
      reportThreeFreshReady(controller, clock);
      assertThatThrownBy(() -> controller.open("operator", "verified recovery"))
          .isInstanceOf(IllegalStateException.class)
          .hasMessage("audit unavailable");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
      verify(recovery).prepareOpen();
      verifyNoMoreInteractions(recovery);
    }

    @Test
    void closeDayWaitsForUnresolvedIntentsBeforePublishingCloseBarriers() {
      final var closeCalls = new ArrayList<String>();
      final var unresolved =
          mock(com.simplematch.quickfixgateway.wal.DurableIntentStore.Entry.class);
      when(recovery.reconcileBeforeClose())
          .thenReturn(List.of(unresolved))
          .thenReturn(List.of());
      final var controller =
          controller(automation(gate, closeCalls::add, clock), auditStore, recovery);
      reportThreeFreshReady(controller, clock);

      final OperationResult closed = controller.closeDay("operator", "manual close");
      assertThat(closed.accepted()).isTrue();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.CLOSED);
      assertThat(closeCalls).isEmpty();

      clock.advance(Duration.ofSeconds(3));
      controller.monitor();
      assertThat(closeCalls).containsExactly("2026-08-11-XTAI");
    }
  }

  @Nested
  class PreOpenQualificationAndClocks {
    private AdjustableClock clock;
    private AdmissionGate gate;
    private TestAuditStore auditStore;
    private GatewayOperationalController controller;

    @BeforeEach
    void setUp() {
      clock = new AdjustableClock(START);
      gate = new AdmissionGate();
      auditStore = new TestAuditStore();
      controller = controller(gate, auditStore, clock);
    }

    @Test
    void replayingOneReadyCollectionCannotQualifyPreOpen() {
      final TradingSystemObservation ready =
          TradingSystemStatusFixtures.readyObservation(clock.instant());

      controller.report(ready);
      controller.report(ready);
      controller.report(ready);

      assertThat(controller.open("operator-1", "replayed sample").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.PRE_OPEN);
    }

    @Test
    void readyReplayAfterFaultCannotRollQualificationClockBackward() {
      final TradingSystemObservation first =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      controller.report(first);
      clock.advance(Duration.ofSeconds(1));
      final TradingSystemObservation second =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      controller.report(second);
      clock.advance(Duration.ofSeconds(1));
      final TradingSystemObservation third =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      controller.report(
          TradingSystemStatusFixtures.withMatchingState(
              third, 0, OperationalComponentState.NOT_READY));

      // A restored snapshot must not replace the highest source-observation timestamp.
      clock.advance(Duration.ofSeconds(1));
      controller.report(first);
      clock.advance(Duration.ofSeconds(1));
      controller.report(second);
      clock.advance(Duration.ofSeconds(1));
      controller.report(third);
      assertThat(controller.open("operator", "replayed pre-fault sources").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.PRE_OPEN);

      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      // Without monotonic high-watermarks, the two replayed reports plus this
      // one fresh report would be miscounted as three independent READY sources.
      assertThat(controller.open("operator", "first post-replay fresh sample").accepted())
          .isFalse();
      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator", "three source-fresh ready observations").accepted())
          .isTrue();
    }

    @Test
    void rejectedFutureTimestampDoesNotPoisonNewReadyCollectionHighWatermark() {
      controller.report(
          TradingSystemStatusFixtures.readyObservation(clock.instant().plus(Duration.ofDays(10))));
      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      reportThreeFreshReady(controller, clock);

      assertThat(controller.open("operator", "three valid source collections").accepted()).isTrue();
    }

    @Test
    void reusedCriticalSourceDoesNotCountAsAnotherReadyCollection() {
      final TradingSystemObservation first =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      controller.report(first);

      clock.advance(Duration.ofSeconds(1));
      final TradingSystemObservation second =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      final List<CriticalConsumerStatus> consumers = new ArrayList<>(second.criticalConsumers());
      consumers.set(0, first.criticalConsumers().get(0));
      controller.report(
          new TradingSystemObservation(
              second.riskStatus(), second.matchingFleet(), consumers, second.kafkaStatus()));

      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator", "one source reused").accepted()).isFalse();

      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator", "three new collections").accepted()).isTrue();
    }

    @Test
    void changingMatchingOwnerResetsThreeCollectionQualification() {
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));

      clock.advance(Duration.ofSeconds(1));
      controller.report(
          withReplacedOwner(
              TradingSystemStatusFixtures.readyObservation(clock.instant()), "replacement-owner"));
      clock.advance(Duration.ofSeconds(1));
      controller.report(
          withReplacedOwner(
              TradingSystemStatusFixtures.readyObservation(clock.instant()), "replacement-owner"));
      assertThat(controller.open("operator", "owner changed").accepted()).isFalse();

      clock.advance(Duration.ofSeconds(1));
      controller.report(
          withReplacedOwner(
              TradingSystemStatusFixtures.readyObservation(clock.instant()), "replacement-owner"));
      assertThat(controller.open("operator", "stable owner evidence").accepted()).isTrue();
    }

    @Test
    void futureDatedSourceObservationsFailClosedInsteadOfRenewingReadiness() {
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial ready").accepted()).isTrue();

      final TradingSystemStatus status =
          controller.report(
              TradingSystemStatusFixtures.readyObservation(clock.instant().plusSeconds(1)));
      assertThat(status.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
    }

    @Test
    void openingRequiresThreeConsecutiveFullyReadyObservations() {
      final TradingSystemObservation ready =
          TradingSystemStatusFixtures.readyObservation(clock.instant());

      controller.report(ready);
      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator-1", "pre-open review").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.PRE_OPEN);

      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator-1", "pre-open review").accepted()).isTrue();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      assertThat(auditStore.entries()).isNotEmpty();
    }

    @Test
    void expiredPreOpenObservationsDoNotCountWithoutMonitorCycle() {
      final TradingSystemObservation ready =
          TradingSystemStatusFixtures.readyObservation(clock.instant());

      controller.report(ready);
      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      clock.advance(Duration.ofSeconds(6));

      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator-1", "first fresh observation").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.PRE_OPEN);

      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator-1", "second fresh observation").accepted()).isFalse();

      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator-1", "third fresh observation").accepted()).isTrue();
    }

    @Test
    void observationsAtFreshnessBoundaryStillQualify() {
      final TradingSystemObservation ready =
          TradingSystemStatusFixtures.readyObservation(clock.instant());

      controller.report(ready);
      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      clock.advance(Duration.ofSeconds(5));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));

      assertThat(controller.open("operator-1", "freshness boundary review").accepted()).isTrue();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
    }
  }

  @Nested
  class CollectionFailuresAndGenerations {
    private AdjustableClock clock;
    private AdmissionGate gate;
    private RecordingClosePort closePort;
    private GatewayOperationalController controller;

    @BeforeEach
    void setUp() {
      clock = new AdjustableClock(START);
      gate = new AdmissionGate();
      closePort = new RecordingClosePort();
      controller = controller(gate, new TestAuditStore(), closePort, clock);
    }

    @Test
    void failedCollectionImmediatelyPausesOpenAndInvalidatesPriorQualification() {
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial source verified").accepted()).isTrue();

      controller.reportCollectionFailure();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator", "one new sample").accepted()).isFalse();
    }

    @Test
    void failedCollectionRetainsTrustedSessionForExplicitRiskClose() {
      reportThreeFreshReady(controller, clock);
      controller.open("operator", "open before source failure");

      controller.reportCollectionFailure();
      assertThat(controller.status().tradingSystemStatus().identity())
          .contains(TradingSystemStatusFixtures.identity());
      controller.closeDay("operator", "session end after failed collection");

      assertThat(gate.state()).isEqualTo(AdmissionGate.State.CLOSED);
      assertThat(closePort.sessionIds())
          .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
    }

    @Test
    void crossedKafkaOffsetReadingsPauseRatherThanClaimConfirmedCorruption() {
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial readiness").accepted()).isTrue();

      clock.advance(Duration.ofSeconds(1));
      final var ready = TradingSystemStatusFixtures.readyObservation(clock.instant());
      final var partitions = new ArrayList<>(ready.matchingFleet().partitions());
      final var owner = partitions.getFirst();
      partitions.set(
          0,
          new MatchingPartitionStatus(
              owner.owner(),
              owner.state(),
              owner.identity(),
              new MatchingPartitionStatus.Progress(
                  owner.progress().recoveryComplete(), 501, 500, Optional.empty()),
              owner.observedAt(),
              owner.reason()));
      final var crossed =
          new TradingSystemObservation(
              ready.riskStatus(),
              new MatchingFleetStatus(partitions, ready.matchingFleet().observedAt()),
              ready.criticalConsumers(),
              ready.kafkaStatus());

      final TradingSystemStatus status = controller.report(crossed);
      assertThat(status.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(status.reasons()).contains("MATCHING_PARTITION_0_OFFSET_SAMPLE_INCONSISTENT");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
    }

    @Test
    void contradictoryNormalizedCriticalProgressStillInterruptsMarket() {
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial readiness").accepted()).isTrue();

      clock.advance(Duration.ofSeconds(1));
      final var ready = TradingSystemStatusFixtures.readyObservation(clock.instant());
      final var consumers = new ArrayList<>(ready.criticalConsumers());
      final var consumer = consumers.getFirst();
      final var progress = new ArrayList<>(consumer.partitionProgress());
      final var first = progress.getFirst();
      progress.set(
          0,
          new ConsumerPartitionProgress(
              first.partitionId(), 501, 500, first.oldestUnprocessedAge()));
      consumers.set(
          0,
          new CriticalConsumerStatus(
              consumer.component(),
              consumer.state(),
              progress,
              consumer.observedAt(),
              consumer.reason()));
      final var contradictory =
          new TradingSystemObservation(
              ready.riskStatus(), ready.matchingFleet(), consumers, ready.kafkaStatus());

      final var status = controller.report(contradictory);
      assertThat(status.readiness()).isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
      assertThat(status.reasons())
          .contains(
              "CRITICAL_CONSUMER_" + consumer.component() + "_PARTITION_0_OFFSET_CONTRADICTION");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
    }

    @Test
    void changingKafkaTopicGenerationResetsPreOpenQualification() {
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));

      for (int index = 1; index <= 2; index++) {
        clock.advance(Duration.ofSeconds(1));
        controller.report(
            withNewKafkaGeneration(TradingSystemStatusFixtures.readyObservation(clock.instant())));
      }
      assertThat(controller.open("operator", "Kafka was recreated").accepted()).isFalse();

      clock.advance(Duration.ofSeconds(1));
      controller.report(
          withNewKafkaGeneration(TradingSystemStatusFixtures.readyObservation(clock.instant())));
      assertThat(controller.open("operator", "new source qualifies").accepted()).isTrue();
    }

    @Test
    void unspecifiedKafkaTopicGenerationIsNeverOpenEligible() {
      final TradingSystemObservation ready =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      final KafkaStatus oldKafka =
          new KafkaStatus(
              ready.kafkaStatus().state(),
              new KafkaStatus.TopicTopology(
                  ready.kafkaStatus().topology().commandPartitionCount(),
                  ready.kafkaStatus().topology().eventPartitionCount()),
              false,
              clock.instant(),
              "READY");
      final TradingSystemObservation unverified =
          new TradingSystemObservation(
              ready.riskStatus(), ready.matchingFleet(), ready.criticalConsumers(), oldKafka);

      assertThat(controller.report(unverified).readiness())
          .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(controller.open("operator", "source not known").accepted()).isFalse();
    }

    @ParameterizedTest
    @EnumSource(RejectedSourceClose.class)
    void rejectedForeignJournalCannotReplaceOpenedRiskCloseTarget(RejectedSourceClose scenario) {
      final AdjustableClock nearClose = new AdjustableClock(Instant.parse("2026-08-11T05:29:00Z"));
      final GatewayOperationalController nearCloseController =
          controller(gate, new TestAuditStore(), closePort, nearClose);
      reportThreeFreshReady(nearCloseController, nearClose);
      assertThat(nearCloseController.open("operator", "verified session").accepted()).isTrue();

      nearClose.advance(Duration.ofSeconds(1));
      final TradingSystemObservation foreign =
          withNewKafkaGeneration(
              withDifferentTradingSession(
                  TradingSystemStatusFixtures.readyObservation(nearClose.instant())));
      final boolean conflict = scenario == RejectedSourceClose.INTEGRITY_CONFLICT;
      final TradingSystemStatus rejected =
          nearCloseController.report(
              conflict
                  ? TradingSystemStatusFixtures.withKafkaEventIdentityConflict(foreign)
                  : foreign);
      assertThat(rejected.readiness())
          .isEqualTo(
              conflict ? TradingReadiness.INTERRUPT_REQUIRED : TradingReadiness.PAUSE_REQUIRED);
      if (scenario == RejectedSourceClose.COLLECTION_LOSS) {
        nearCloseController.reportCollectionFailure();
      }
      nearCloseController.closeDay("operator", "close verified session");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.CLOSED);
      assertThat(closePort.sessionIds())
          .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
      assertThat(nearCloseController.status().tradingSystemStatus().identity())
          .contains(TradingSystemStatusFixtures.identity());
    }

    @Test
    void openedTradingSessionCannotBeReplacedOnSameJournal() {
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "verified session").accepted()).isTrue();
      for (int index = 0; index < 3; index++) {
        clock.advance(Duration.ofSeconds(1));
        controller.report(
            withDifferentTradingSession(
                TradingSystemStatusFixtures.readyObservation(clock.instant())));
      }
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator", "foreign session").accepted()).isFalse();
      controller.closeDay("operator", "close verified session");
      assertThat(closePort.sessionIds())
          .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
    }

    @ParameterizedTest
    @EnumSource(ChangedTopic.class)
    void conflictingTopicGenerationAtSameSourceTimeIsUntrusted(ChangedTopic changedTopic) {
      final TradingSystemObservation ready =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      controller.report(ready);

      assertThat(controller.report(withChangedTopic(ready, changedTopic)).readiness())
          .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(controller.open("operator", "conflicting source").accepted()).isFalse();
    }

    @ParameterizedTest
    @EnumSource(ChangedTopic.class)
    void openedJournalGenerationCannotBeReplacedByNewReadySamples(ChangedTopic changedTopic) {
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial source verified").accepted()).isTrue();

      clock.advance(Duration.ofSeconds(1));
      assertThat(
              controller
                  .report(
                      withChangedTopic(
                          TradingSystemStatusFixtures.readyObservation(clock.instant()),
                          changedTopic))
                  .readiness())
          .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      controller.reportCollectionFailure();
      for (int index = 0; index < 3; index++) {
        clock.advance(Duration.ofSeconds(1));
        assertThat(
                controller
                    .report(
                        withChangedTopic(
                            TradingSystemStatusFixtures.readyObservation(clock.instant()),
                            changedTopic))
                    .readiness())
            .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      }
      assertThat(controller.open("operator", "foreign journal").accepted()).isFalse();
      for (int index = 0; index < 3; index++) {
        clock.advance(Duration.ofSeconds(1));
        controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
        if (index < 2) {
          assertThat(controller.open("operator", "incomplete recovery").accepted()).isFalse();
        }
      }
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
      assertThat(controller.open("operator", "original journal restored").accepted()).isTrue();
    }

    @Test
    void regressedCaughtUpKafkaBoundaryCannotKeepGatewayOpen() {
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial source verified").accepted()).isTrue();

      clock.advance(Duration.ofSeconds(1));
      controller.report(
          withMatchingOffsets(
              TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      clock.advance(Duration.ofSeconds(1));
      final TradingSystemStatus regressed =
          controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));

      assertThat(regressed.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator", "regressed boundary").accepted()).isFalse();

      for (int index = 0; index < 3; index++) {
        clock.advance(Duration.ofSeconds(1));
        assertThat(
                controller
                    .report(TradingSystemStatusFixtures.readyObservation(clock.instant()))
                    .readiness())
            .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      }
      for (int index = 0; index < 3; index++) {
        clock.advance(Duration.ofSeconds(1));
        controller.report(
            withMatchingOffsets(
                TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
        if (index < 2) {
          assertThat(controller.open("operator", "incomplete recovery").accepted()).isFalse();
        }
      }
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator", "three recovered boundaries").accepted()).isTrue();
    }
  }

  @Nested
  class QuarantineAndPauseStickiness {
    private AdjustableClock clock;
    private AdmissionGate gate;
    private GatewayOperationalController controller;

    @BeforeEach
    void setUp() {
      clock = new AdjustableClock(START);
      gate = new AdmissionGate();
      controller = controller(gate, new TestAuditStore(), clock);
    }

    @Test
    void replayAfterNewerQuarantinedEvidenceCannotClearDurableQuarantine() {
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "verified open").accepted()).isTrue();

      clock.advance(Duration.ofSeconds(1));
      controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
      clock.advance(Duration.ofSeconds(1));
      final TradingSystemObservation replayedPostQuarantineReady =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      clock.advance(Duration.ofSeconds(1));
      controller.report(
          TradingSystemStatusFixtures.withMatchingState(
              TradingSystemStatusFixtures.readyObservation(clock.instant()),
              0,
              OperationalComponentState.NOT_READY));
      controller.report(replayedPostQuarantineReady);

      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
      assertThat(controller.open("operator", "replayed quarantine recovery").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);

      clock.advance(Duration.ofSeconds(1));
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "fresh recovery observations").accepted()).isTrue();
    }

    @Test
    void normalizedReadyReportWithSaturatedCapacityCannotGrantOrKeepOpen() {
      for (int index = 0; index < 3; index++) {
        controller.report(
            withInputOccupancy(
                TradingSystemStatusFixtures.readyObservation(clock.instant()), 1024));
        clock.advance(Duration.ofSeconds(1));
      }
      assertThat(controller.open("operator", "saturated input").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.PRE_OPEN);

      for (int index = 0; index < 3; index++) {
        controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
        clock.advance(Duration.ofSeconds(1));
      }
      assertThat(controller.open("operator", "missing capacity").accepted()).isFalse();
      for (int index = 0; index < 3; index++) {
        controller.report(
            withInputOccupancy(TradingSystemStatusFixtures.readyObservation(clock.instant()), 0));
        clock.advance(Duration.ofSeconds(1));
      }
      assertThat(controller.open("operator", "healthy sources").accepted()).isTrue();
      clock.advance(Duration.ofSeconds(1));
      final var status =
          controller.report(
              withInputOccupancy(
                  TradingSystemStatusFixtures.readyObservation(clock.instant()), 1024));
      assertThat(status.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(status.reasons()).contains("MATCHING_PARTITION_0_NATIVE_CAPACITY_SATURATED");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
    }

    @Test
    void unsafeRecoveryPausesNewOrdersAndRequiresExplicitReopen() {
      final TradingSystemObservation ready =
          TradingSystemStatusFixtures.readyObservation(clock.instant());

      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator-1", "open").accepted()).isTrue();

      controller.report(
          TradingSystemStatusFixtures.withMatchingState(
              ready, 4, OperationalComponentState.NOT_READY));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);

      // Recovery qualification must start after the latest verified source sample,
      // not reuse the current timestamp following the replayed pre-fault observation.
      clock.advance(Duration.ofSeconds(1));
      reportThreeFreshReady(controller, clock);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator-1", "recovery verified").accepted()).isTrue();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
    }

    @Test
    void sourceProgressHistoryNeverOverridesGlobalStrictPauseOrManualReopen() {
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial source verified").accepted()).isTrue();

      clock.advance(Duration.ofSeconds(1));
      assertThat(
              controller
                  .report(
                      withMatchingOffsets(
                          TradingSystemStatusFixtures.readyObservation(clock.instant()), 500, 502))
                  .readiness())
          .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.matchingProgress().trusted()).isTrue();
      final Instant firstBacklogAt = clock.instant();
      assertThat(
              controller.matchingProgress().partitions().getFirst().backlog().firstObservedAt())
          .contains(firstBacklogAt);

      clock.advance(Duration.ofSeconds(1));
      controller.report(
          withMatchingOffsets(
              TradingSystemStatusFixtures.readyObservation(clock.instant()), 501, 503));
      final var source = controller.matchingProgress().partitions().getFirst();
      assertThat(source.backlog().firstObservedAt()).contains(firstBacklogAt);
      assertThat(source.backlog().lastDurableAdvanceAt()).contains(clock.instant());
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);

      clock.advance(Duration.ofSeconds(1));
      controller.report(
          withMatchingOffsets(
              TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
      assertThat(
              controller.matchingProgress().partitions().getFirst().backlog().firstObservedAt())
          .isEmpty();
      assertThat(controller.open("operator", "one zero-lag sample").accepted()).isFalse();
      for (int index = 0; index < 3; index++) {
        clock.advance(Duration.ofSeconds(1));
        controller.report(
            withMatchingOffsets(
                TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
      }
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator", "three new safe samples").accepted()).isTrue();

      controller.reportCollectionFailure();
      assertThat(controller.matchingProgress().trusted()).isFalse();
      assertThat(controller.matchingProgress().partitions()).isEmpty();
    }

    @Test
    void regressedBoundaryCannotReleaseStickyQuarantine() {
      reportThreeFreshReady(controller, clock);
      controller.open("operator", "initial source verified");
      clock.advance(Duration.ofSeconds(1));
      controller.report(
          withMatchingOffsets(
              TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
      controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
      clock.advance(Duration.ofSeconds(1));
      final TradingSystemStatus status =
          controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(status.readiness()).isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
      assertThat(controller.open("operator", "regressed recovery").accepted()).isFalse();
    }

    @Test
    void rejectedPreQuarantineReplayRemainsPausedInStatusUntilFreshCollection() {
      final TradingSystemObservation oldReady =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial verified open").accepted()).isTrue();

      clock.advance(Duration.ofSeconds(1));
      controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
      clock.advance(Duration.ofSeconds(1));
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "fresh recovery").accepted()).isTrue();

      final TradingSystemStatus rejected = controller.report(oldReady);
      assertThat(rejected.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(rejected.reasons())
          .containsExactly("OBSERVATION_NOT_FRESH_AFTER_DURABLE_QUARANTINE");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.status().tradingSystemStatus().reasons())
          .containsExactlyElementsOf(rejected.reasons());

      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator", "one fresh sample").accepted()).isFalse();
    }

    @Test
    void oldReadyObservationsCannotClearDurableQuarantineAfterInterruption() {
      final TradingSystemObservation oldReady =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial open").accepted()).isTrue();

      clock.advance(Duration.ofSeconds(1));
      controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
      for (int index = 0; index < 3; index++) {
        controller.report(oldReady);
      }
      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
      assertThat(controller.open("operator", "old ready evidence").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);

      clock.advance(Duration.ofSeconds(1));
      final TradingSystemObservation freshReady =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      controller.report(freshReady);
      controller.report(oldReady);
      controller.report(oldReady);
      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(controller.open("operator", "interleaved old evidence").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);

      clock.advance(Duration.ofSeconds(1));
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "fresh verified recovery").accepted()).isTrue();
      final var reopenedReady = TradingSystemStatusFixtures.readyObservation(clock.instant());
      controller.report(reopenedReady);
      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);

      clock.advance(Duration.ofSeconds(1));
      final var next = TradingSystemStatusFixtures.readyObservation(clock.instant());
      final var partial =
          new TradingSystemObservation(
              reopenedReady.riskStatus(),
              next.matchingFleet(),
              next.criticalConsumers(),
              next.kafkaStatus());
      assertThat(
              controller
                  .report(TradingSystemStatusFixtures.withKafkaEventIdentityConflict(partial))
                  .readiness())
          .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
      final var preQuarantine =
          new TradingSystemObservation(
              oldReady.riskStatus(),
              next.matchingFleet(),
              next.criticalConsumers(),
              next.kafkaStatus());
      assertThat(
              controller
                  .report(TradingSystemStatusFixtures.withKafkaEventIdentityConflict(preQuarantine))
                  .readiness())
          .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
      assertThat(controller.status().tradingSystemStatus().readiness())
          .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    }

    @Test
    void quarantineRecoveryRejectsOldIndividualMatchingOwnerObservation() {
      final TradingSystemObservation oldReady =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator", "initial open").accepted()).isTrue();
      clock.advance(Duration.ofSeconds(1));
      controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);

      clock.advance(Duration.ofSeconds(1));
      final TradingSystemObservation fresh =
          TradingSystemStatusFixtures.readyObservation(clock.instant());
      final var partitions = new ArrayList<>(fresh.matchingFleet().partitions());
      final var owner = partitions.get(4);
      partitions.set(
          4,
          new MatchingPartitionStatus(
              owner.owner(),
              owner.state(),
              owner.identity(),
              new MatchingPartitionStatus.Progress(
                  owner.progress().recoveryComplete(),
                  owner.progress().committedOffset(),
                  owner.progress().endOffset(),
                  Optional.empty()),
              oldReady.matchingFleet().partitions().get(4).observedAt(),
              owner.reason()));
      final TradingSystemObservation inconsistent =
          new TradingSystemObservation(
              fresh.riskStatus(),
              new MatchingFleetStatus(partitions, fresh.matchingFleet().observedAt()),
              fresh.criticalConsumers(),
              fresh.kafkaStatus());

      controller.report(inconsistent);
      controller.report(inconsistent);
      controller.report(inconsistent);
      assertThat(controller.open("operator", "owner-4 old observation").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
    }
  }

  @Nested
  class StalenessAndSessionClose {
    private AdmissionGate gate;

    @BeforeEach
    void setUp() {
      gate = new AdmissionGate();
    }

    @Test
    void statusSilenceAutomaticallyPausesOpenGateway() {
      final AdjustableClock clock = new AdjustableClock(START);
      final GatewayOperationalController controller = controller(gate, new TestAuditStore(), clock);
      reportThreeFreshReady(controller, clock);
      controller.open("operator-1", "open");
      clock.advance(Duration.ofSeconds(6));

      assertThat(controller.monitor().readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
    }

    @Test
    void stalePauseRequiresThreeNewHealthyObservationsBeforeReopen() {
      final AdjustableClock clock = new AdjustableClock(START);
      final GatewayOperationalController controller = controller(gate, new TestAuditStore(), clock);
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator-1", "open").accepted()).isTrue();
      clock.advance(Duration.ofSeconds(6));
      controller.monitor();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);

      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.status().tradingSystemStatus().isOpenEligible()).isTrue();
      controller.status();
      controller.status();
      assertThat(controller.open("operator-1", "first recovery observation").accepted()).isFalse();

      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(controller.open("operator-1", "second recovery observation").accepted()).isFalse();

      clock.advance(Duration.ofSeconds(1));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator-1", "third recovery observation").accepted()).isTrue();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
    }

    @Test
    void wallClockCutoffAndMidnightNeverAutoCloseOrAutoOpenSession() {
      final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T05:29:00Z"));
      final RecordingClosePort closePort = new RecordingClosePort();
      final GatewayOperationalController controller =
          controller(gate, new TestAuditStore(), closePort, clock);
      reportThreeFreshReady(controller, clock);
      assertThat(controller.open("operator-1", "open").accepted()).isTrue();

      // Passing 13:30 Asia/Taipei (05:30Z) and midnight keeps OPEN while fresh observations arrive.
      clock.advance(Duration.ofMinutes(2));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      controller.monitor();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      assertThat(closePort.sessionIds()).isEmpty();

      clock.advance(Duration.ofHours(12));
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      controller.monitor();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      assertThat(closePort.sessionIds()).isEmpty();

      // Only explicit authorized closeDay closes the session and requests Risk closure.
      assertThat(controller.closeDay("operator-1", "authorized end of day").accepted()).isTrue();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.CLOSED);
      assertThat(closePort.sessionIds())
          .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
      assertThat(controller.open("operator-1", "reopen closed session").accepted()).isFalse();
    }

    @Test
    void closeWorkflowRetriesAfterTemporaryRiskFailure() {
      final AdjustableClock clock = new AdjustableClock(START);
      final FailOnceClosePort closePort = new FailOnceClosePort();
      final GatewayOperationalController controller =
          controller(gate, new TestAuditStore(), closePort, clock);
      reportThreeFreshReady(controller, clock);
      controller.open("operator-1", "open");

      controller.closeDay("operator-1", "authorized end of day");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.CLOSED);
      assertThat(closePort.attempts()).isEqualTo(1);

      clock.advance(Duration.ofSeconds(2));
      controller.monitor();
      controller.monitor();

      assertThat(closePort.attempts()).isEqualTo(2);
      assertThat(closePort.sessionIds())
          .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
    }

    @Test
    void statusQueryDoesNotRetryPendingRiskClosure() {
      final AdjustableClock clock = new AdjustableClock(START);
      final FailOnceClosePort closePort = new FailOnceClosePort();
      final GatewayOperationalController controller =
          controller(gate, new TestAuditStore(), closePort, clock);

      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      controller.closeDay("operator-1", "authorized end of day");
      assertThat(closePort.attempts()).isEqualTo(1);

      clock.advance(Duration.ofSeconds(2));
      controller.status();
      assertThat(closePort.attempts()).isEqualTo(1);

      controller.monitor();
      assertThat(closePort.attempts()).isEqualTo(2);
    }

    @Test
    void explicitCloseStopsAdmissionBeforeRequestingRiskClosure() {
      final AdjustableClock clock = new AdjustableClock(START);
      final List<AdmissionGate.State> observedStates = new ArrayList<>();
      final GatewayOperationalController controller =
          controller(
              gate,
              new TestAuditStore(),
              tradingSessionId -> observedStates.add(gate.state()),
              clock);
      final TradingSystemObservation ready =
          TradingSystemStatusFixtures.readyObservation(clock.instant());

      controller.report(ready);
      controller.closeDay("operator-1", "session end");

      assertThat(gate.state()).isEqualTo(AdmissionGate.State.CLOSED);
      assertThat(observedStates).containsExactly(AdmissionGate.State.CLOSED);
    }
  }

  private GatewayOperationalController controller(
      AdmissionGate gate, TestAuditStore auditStore, Clock clock) {
    return controller(gate, auditStore, tradingSessionId -> {}, clock);
  }

  private GatewayOperationalController controller(
      AdmissionGate gate,
      TestAuditStore auditStore,
      TradingSessionClosePort closePort,
      Clock clock) {
    return controller(
        automation(gate, closePort, clock), auditStore, mock(DurableIntentReplayService.class));
  }

  private GatewayOperationalController controller(
      GatewayAdmissionAutomation automation,
      OperationAuditStore auditStore,
      DurableIntentReplayService recovery) {
    return new GatewayOperationalController(
        automation,
        new TradingSystemStatusEvaluator(
            MatchingTopologyProfile.FIVE_PARTITIONS,
            Duration.ofSeconds(5),
            Duration.ofSeconds(30),
            Duration.ofSeconds(120)),
        auditStore,
        recovery);
  }

  private GatewayAdmissionAutomation automation(
      AdmissionGate gate, TradingSessionClosePort closePort, Clock clock) {
    return new GatewayAdmissionAutomation(
        gate,
        new OperationalPolicy(
            new OperationalPolicy.AdmissionThresholds(
                3, Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofSeconds(120))),
        closePort,
        clock);
  }

  private static void reportThreeFreshReady(
      GatewayOperationalController controller, AdjustableClock clock) {
    for (int index = 0; index < 3; index++) {
      if (index > 0) {
        clock.advance(Duration.ofSeconds(1));
      }
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    }
  }

  private static TradingSystemObservation withInputOccupancy(
      TradingSystemObservation source, long occupancy) {
    final var partitions = new ArrayList<>(source.matchingFleet().partitions());
    final var first = partitions.getFirst();
    final var capacity =
        new MatchingNativeCapacity(
            new MatchingNativeCapacity.Ring(1024, occupancy, 1024),
            new MatchingNativeCapacity.Ring(1024, 0, 0),
            0,
            0,
            819201);
    partitions.set(
        0,
        new MatchingPartitionStatus(
            first.owner(),
            first.state(),
            first.identity(),
            new MatchingPartitionStatus.Progress(
                first.progress().recoveryComplete(),
                first.progress().committedOffset(),
                first.progress().endOffset(),
                Optional.of(capacity)),
            first.observedAt(),
            first.reason()));
    return new TradingSystemObservation(
        source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(),
        source.kafkaStatus());
  }

  private static TradingSystemObservation withMatchingOffsets(
      TradingSystemObservation source, long committed, long visibleEnd) {
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(source.matchingFleet().partitions());
    final MatchingPartitionStatus first = partitions.getFirst();
    partitions.set(
        0,
        new MatchingPartitionStatus(
            first.owner(),
            first.state(),
            first.identity(),
            new MatchingPartitionStatus.Progress(
                first.progress().recoveryComplete(), committed, visibleEnd, Optional.empty()),
            first.observedAt(),
            first.reason()));
    return new TradingSystemObservation(
        source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(),
        source.kafkaStatus());
  }

  private static TradingSystemObservation withReplacedOwner(
      TradingSystemObservation source, String newOwner) {
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(source.matchingFleet().partitions());
    final MatchingPartitionStatus first = partitions.getFirst();
    partitions.set(
        0,
        new MatchingPartitionStatus(
            new MatchingPartitionStatus.OwnerRef(first.owner().partitionId(), newOwner),
            first.state(),
            first.identity(),
            new MatchingPartitionStatus.Progress(
                first.progress().recoveryComplete(),
                first.progress().committedOffset(),
                first.progress().endOffset(),
                Optional.empty()),
            first.observedAt(),
            first.reason()));
    return new TradingSystemObservation(
        source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(),
        source.kafkaStatus());
  }

  private static TradingSystemObservation withNewKafkaGeneration(TradingSystemObservation source) {
    final KafkaStatus kafka = source.kafkaStatus();
    return new TradingSystemObservation(
        source.riskStatus(),
        source.matchingFleet(),
        source.criticalConsumers(),
        new KafkaStatus(
            kafka.state(),
            new KafkaStatus.TopicTopology(
                kafka.topology().commandPartitionCount(),
                kafka.topology().eventPartitionCount(),
                "new-command-topic-id",
                "new-events-topic-id"),
            kafka.sameEventIdDifferentPayload(),
            kafka.observedAt(),
            kafka.reason()));
  }

  private static TradingSystemObservation withDifferentTradingSession(
      TradingSystemObservation source) {
    final TradingIdentity original = source.riskStatus().identity();
    final TradingIdentity foreign =
        new TradingIdentity(
            "foreign-trading-session",
            original.artifact(),
            original.schemas(),
            original.matchingAlgorithmVersion(),
            original.matchingImageIdentity());
    final var partitions =
        source.matchingFleet().partitions().stream()
            .map(
                partition ->
                    new MatchingPartitionStatus(
                        partition.owner(),
                        partition.state(),
                        foreign,
                        partition.progress(),
                        partition.observedAt(),
                        partition.reason()))
            .toList();
    return new TradingSystemObservation(
        new RiskStatus(
            source.riskStatus().state(),
            foreign,
            source.riskStatus().observedAt(),
            source.riskStatus().reason()),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(),
        source.kafkaStatus());
  }

  private static TradingSystemObservation withChangedTopic(
      TradingSystemObservation source, ChangedTopic changedTopic) {
    final KafkaStatus kafka = source.kafkaStatus();
    return new TradingSystemObservation(
        source.riskStatus(),
        source.matchingFleet(),
        source.criticalConsumers(),
        new KafkaStatus(
            kafka.state(),
            new KafkaStatus.TopicTopology(
                kafka.topology().commandPartitionCount(),
                kafka.topology().eventPartitionCount(),
                changedTopic == ChangedTopic.COMMANDS
                    ? "new-command-topic-id"
                    : kafka.topology().commandTopicId(),
                changedTopic == ChangedTopic.EVENTS
                    ? "new-events-topic-id"
                    : kafka.topology().eventTopicId()),
            kafka.sameEventIdDifferentPayload(),
            kafka.observedAt(),
            kafka.reason()));
  }

  private enum RejectedSourceClose {
    MANUAL,
    COLLECTION_LOSS,
    INTEGRITY_CONFLICT
  }

  private enum ChangedTopic {
    COMMANDS,
    EVENTS
  }

  private static final class TestAuditStore implements OperationAuditStore {
    private final List<OperationAudit> entries = new ArrayList<>();

    @Override
    public void append(OperationAudit audit) {
      entries.add(audit);
    }

    List<OperationAudit> entries() {
      return List.copyOf(entries);
    }
  }

  private static final class RecordingClosePort implements TradingSessionClosePort {
    private final List<String> sessionIds = new ArrayList<>();

    @Override
    public void close(String tradingSessionId) {
      sessionIds.add(tradingSessionId);
    }

    List<String> sessionIds() {
      return List.copyOf(sessionIds);
    }
  }

  private static final class FailOnceClosePort implements TradingSessionClosePort {
    private int attempts;
    private final List<String> sessionIds = new ArrayList<>();

    @Override
    public void close(String tradingSessionId) {
      attempts++;
      if (attempts == 1) {
        throw new RetryableTradingSessionCloseException(
            "Risk temporarily unavailable", new IllegalStateException("unavailable"));
      }
      sessionIds.add(tradingSessionId);
    }

    int attempts() {
      return attempts;
    }

    List<String> sessionIds() {
      return List.copyOf(sessionIds);
    }
  }

  private static final class AdjustableClock extends Clock {
    private Instant instant;

    private AdjustableClock(Instant instant) {
      this.instant = instant;
    }

    @Override
    public ZoneId getZone() {
      return ZoneId.of("UTC");
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return instant;
    }

    void advance(Duration duration) {
      instant = instant.plus(duration);
    }
  }
}
