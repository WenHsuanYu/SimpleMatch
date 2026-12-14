package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.fix.GatewayAdmissionGate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class GatewayOperationalControllerTest {
  private static final ZoneId TAIPEI = ZoneId.of("Asia/Taipei");

  @Test
  void replayingOneReadyCollectionCannotQualifyPreOpen() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(ready);
    controller.report(ready);
    controller.report(ready);

    assertThat(controller.open("operator-1", "replayed sample").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.PRE_OPEN);
  }

  @Test
  void readyReplayAfterFaultCannotRollQualificationClockBackward() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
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
    controller.report(TradingSystemStatusFixtures.withMatchingState(
        third, 0, OperationalComponentState.NOT_READY));

    // A restored snapshot must not replace the highest source-observation timestamp.
    clock.advance(Duration.ofSeconds(1));
    controller.report(first);
    clock.advance(Duration.ofSeconds(1));
    controller.report(second);
    clock.advance(Duration.ofSeconds(1));
    controller.report(third);
    assertThat(controller.open("operator", "replayed pre-fault sources").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.PRE_OPEN);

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
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);

    controller.report(TradingSystemStatusFixtures.readyObservation(
        clock.instant().plus(Duration.ofDays(10))));
    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    reportThreeFreshReady(controller, clock);

    assertThat(controller.open("operator", "three valid source collections").accepted())
        .isTrue();
  }

  @Test
  void replayAfterNewerQuarantinedEvidenceCannotClearDurableQuarantine() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "verified open").accepted()).isTrue();

    clock.advance(Duration.ofSeconds(1));
    controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
    clock.advance(Duration.ofSeconds(1));
    final TradingSystemObservation replayedPostQuarantineReady =
        TradingSystemStatusFixtures.readyObservation(clock.instant());
    clock.advance(Duration.ofSeconds(1));
    controller.report(TradingSystemStatusFixtures.withMatchingState(
        TradingSystemStatusFixtures.readyObservation(clock.instant()),
        0, OperationalComponentState.NOT_READY));
    controller.report(replayedPostQuarantineReady);

    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    assertThat(controller.open("operator", "replayed quarantine recovery").accepted())
        .isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);

    clock.advance(Duration.ofSeconds(1));
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "fresh recovery observations").accepted())
        .isTrue();
  }

  @Test
  void failedCollectionImmediatelyPausesOpenAndInvalidatesPriorQualification() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "initial source verified").accepted()).isTrue();

    controller.reportCollectionFailure();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    clock.advance(Duration.ofSeconds(1));
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    assertThat(controller.open("operator", "one new sample").accepted()).isFalse();
  }

  @Test
  void failedCollectionRetainsTrustedSessionForExplicitRiskClose() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final RecordingClosePort closePort = new RecordingClosePort();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), closePort, clock);
    reportThreeFreshReady(controller, clock);
    controller.open("operator", "open before source failure");

    controller.reportCollectionFailure();
    assertThat(controller.status().tradingSystemStatus().identity())
        .contains(TradingSystemStatusFixtures.identity());
    controller.closeDay("operator", "session end after failed collection");

    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.CLOSED);
    assertThat(closePort.sessionIds())
        .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
  }

  @Test
  void failedCollectionDoesNotBlockAutomaticSessionClose() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T05:29:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final RecordingClosePort closePort = new RecordingClosePort();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), closePort, clock);
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    clock.advance(Duration.ofMinutes(2));

    controller.reportCollectionFailure();

    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.CLOSED);
    assertThat(closePort.sessionIds())
        .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
  }

  @Test
  void crossedKafkaOffsetReadingsPauseRatherThanClaimConfirmedCorruption() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "initial readiness").accepted()).isTrue();

    clock.advance(Duration.ofSeconds(1));
    final var ready = TradingSystemStatusFixtures.readyObservation(clock.instant());
    final var partitions = new ArrayList<>(ready.matchingFleet().partitions());
    final var owner = partitions.getFirst();
    partitions.set(0, new MatchingPartitionStatus(
        owner.partitionId(), owner.ownerId(), owner.state(), owner.identity(),
        owner.ownershipPermit(), owner.recoveryComplete(), 501, 500,
        owner.observedAt(), owner.reason()));
    final var crossed = new TradingSystemObservation(
        ready.riskStatus(),
        new MatchingFleetStatus(partitions, ready.matchingFleet().observedAt()),
        ready.criticalConsumers(), ready.kafkaStatus());

    final TradingSystemStatus status = controller.report(crossed);
    assertThat(status.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(status.reasons()).contains("MATCHING_PARTITION_0_OFFSET_SAMPLE_INCONSISTENT");
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
  }

  @Test
  void contradictoryNormalizedCriticalProgressStillInterruptsTheMarket() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "initial readiness").accepted()).isTrue();

    clock.advance(Duration.ofSeconds(1));
    final var ready = TradingSystemStatusFixtures.readyObservation(clock.instant());
    final var consumers = new ArrayList<>(ready.criticalConsumers());
    final var consumer = consumers.getFirst();
    final var progress = new ArrayList<>(consumer.partitionProgress());
    final var first = progress.getFirst();
    progress.set(0, new ConsumerPartitionProgress(first.partitionId(), 501, 500,
        first.oldestUnprocessedAge()));
    consumers.set(0, new CriticalConsumerStatus(consumer.component(), consumer.state(),
        progress, consumer.observedAt(), consumer.reason()));
    final var contradictory = new TradingSystemObservation(ready.riskStatus(),
        ready.matchingFleet(), consumers, ready.kafkaStatus());

    final var status = controller.report(contradictory);
    assertThat(status.readiness()).isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    assertThat(status.reasons()).contains(
        "CRITICAL_CONSUMER_" + consumer.component() + "_PARTITION_0_OFFSET_CONTRADICTION");
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
  }

  @Test
  void normalizedReadyReportWithSaturatedCapacityCannotGrantOrKeepOpen() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final var controller = controller(gate, new TestAuditStore(), clock);
    for (int index = 0; index < 3; index++) {
      controller.report(withInputOccupancy(
          TradingSystemStatusFixtures.readyObservation(clock.instant()), 1024));
      clock.advance(Duration.ofSeconds(1));
    }
    assertThat(controller.open("operator", "saturated input").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.PRE_OPEN);

    for (int index = 0; index < 3; index++) {
      controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
      clock.advance(Duration.ofSeconds(1));
    }
    assertThat(controller.open("operator", "missing capacity").accepted()).isFalse();
    for (int index = 0; index < 3; index++) {
      controller.report(withInputOccupancy(
          TradingSystemStatusFixtures.readyObservation(clock.instant()), 0));
      clock.advance(Duration.ofSeconds(1));
    }
    assertThat(controller.open("operator", "healthy sources").accepted()).isTrue();
    clock.advance(Duration.ofSeconds(1));
    final var status = controller.report(withInputOccupancy(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), 1024));
    assertThat(status.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(status.reasons()).contains("MATCHING_PARTITION_0_NATIVE_CAPACITY_SATURATED");
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
  }

  private static TradingSystemObservation withInputOccupancy(
      TradingSystemObservation source, long occupancy) {
    final var partitions = new ArrayList<>(source.matchingFleet().partitions());
    final var first = partitions.getFirst();
    final var capacity = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, occupancy, 1024),
        new MatchingNativeCapacity.Ring(1024, 0, 0), 0, 0, 819201);
    partitions.set(0, new MatchingPartitionStatus(first.partitionId(), first.ownerId(),
        first.state(), first.identity(), first.ownershipPermit(), first.recoveryComplete(),
        first.committedOffset(), first.endOffset(), first.observedAt(), first.reason(),
        java.util.Optional.of(capacity)));
    return new TradingSystemObservation(source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(), source.kafkaStatus());
  }

  @Test
  void reusedCriticalSourceDoesNotCountAsAnotherReadyCollection() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    final TradingSystemObservation first =
        TradingSystemStatusFixtures.readyObservation(clock.instant());
    controller.report(first);

    clock.advance(Duration.ofSeconds(1));
    final TradingSystemObservation second =
        TradingSystemStatusFixtures.readyObservation(clock.instant());
    final List<CriticalConsumerStatus> consumers = new ArrayList<>(second.criticalConsumers());
    consumers.set(0, first.criticalConsumers().get(0));
    controller.report(new TradingSystemObservation(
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
  void changingMatchingOwnerResetsTheThreeCollectionQualification() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));

    clock.advance(Duration.ofSeconds(1));
    controller.report(withReplacedOwner(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), "replacement-owner"));
    clock.advance(Duration.ofSeconds(1));
    controller.report(withReplacedOwner(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), "replacement-owner"));
    assertThat(controller.open("operator", "owner changed").accepted()).isFalse();

    clock.advance(Duration.ofSeconds(1));
    controller.report(withReplacedOwner(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), "replacement-owner"));
    assertThat(controller.open("operator", "stable owner evidence").accepted()).isTrue();
  }

  @Test
  void changingKafkaTopicGenerationResetsPreOpenQualification() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));

    for (int index = 1; index <= 2; index++) {
      clock.advance(Duration.ofSeconds(1));
      controller.report(withNewKafkaGeneration(
          TradingSystemStatusFixtures.readyObservation(clock.instant())));
    }
    assertThat(controller.open("operator", "Kafka was recreated").accepted()).isFalse();

    clock.advance(Duration.ofSeconds(1));
    controller.report(withNewKafkaGeneration(
        TradingSystemStatusFixtures.readyObservation(clock.instant())));
    assertThat(controller.open("operator", "new source qualifies").accepted()).isTrue();
  }

  @Test
  void unspecifiedKafkaTopicGenerationIsNeverOpenEligible() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());
    final KafkaStatus oldKafka = new KafkaStatus(
        ready.kafkaStatus().state(), ready.kafkaStatus().commandPartitionCount(),
        ready.kafkaStatus().eventPartitionCount(), false, clock.instant(), "READY");
    final TradingSystemObservation unverified = new TradingSystemObservation(
        ready.riskStatus(), ready.matchingFleet(), ready.criticalConsumers(), oldKafka);

    assertThat(controller.report(unverified).readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(controller.open("operator", "source not known").accepted()).isFalse();
  }

  @Test
  void futureDatedSourceObservationsFailClosedInsteadOfRenewingReadiness() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "initial ready").accepted()).isTrue();

    final TradingSystemStatus status = controller.report(
        TradingSystemStatusFixtures.readyObservation(clock.instant().plusSeconds(1)));
    assertThat(status.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
  }

  @Test
  void openingRequiresThreeConsecutiveFullyReadyObservations() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final TestAuditStore auditStore = new TestAuditStore();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, auditStore, clock);
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(ready);
    clock.advance(Duration.ofSeconds(1));
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    assertThat(controller.open("operator-1", "pre-open review").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.PRE_OPEN);

    clock.advance(Duration.ofSeconds(1));
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    assertThat(controller.open("operator-1", "pre-open review").accepted()).isTrue();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    assertThat(auditStore.entries()).isNotEmpty();
  }

  @Test
  void unsafeRecoveryPausesNewOrdersAndRequiresExplicitReopen() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator-1", "open").accepted()).isTrue();

    controller.report(
        TradingSystemStatusFixtures.withMatchingState(
            ready, 4, OperationalComponentState.NOT_READY));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);

    // Recovery qualification must start after the latest verified source sample,
    // not reuse the current timestamp following the replayed pre-fault observation.
    clock.advance(Duration.ofSeconds(1));
    reportThreeFreshReady(controller, clock);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator-1", "recovery verified").accepted()).isTrue();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
  }

  @Test
  void sourceProgressHistoryNeverOverridesGlobalStrictPauseOrManualReopen() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "initial source verified").accepted()).isTrue();

    clock.advance(Duration.ofSeconds(1));
    assertThat(controller.report(withMatchingOffsets(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), 500, 502))
        .readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.matchingProgress().trusted()).isTrue();
    final Instant firstBacklogAt = clock.instant();
    assertThat(controller.matchingProgress().partitions().getFirst().firstObservedBacklogAt())
        .contains(firstBacklogAt);

    clock.advance(Duration.ofSeconds(1));
    controller.report(withMatchingOffsets(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), 501, 503));
    final var source = controller.matchingProgress().partitions().getFirst();
    assertThat(source.firstObservedBacklogAt()).contains(firstBacklogAt);
    assertThat(source.lastDurableAdvanceAt()).contains(clock.instant());
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);

    clock.advance(Duration.ofSeconds(1));
    controller.report(withMatchingOffsets(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
    assertThat(controller.matchingProgress().partitions().getFirst().firstObservedBacklogAt())
        .isEmpty();
    assertThat(controller.open("operator", "one zero-lag sample").accepted()).isFalse();
    for (int index = 0; index < 3; index++) {
      clock.advance(Duration.ofSeconds(1));
      controller.report(withMatchingOffsets(
          TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
    }
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator", "three new safe samples").accepted()).isTrue();

    controller.reportCollectionFailure();
    assertThat(controller.matchingProgress().trusted()).isFalse();
    assertThat(controller.matchingProgress().partitions()).isEmpty();
  }

  private static TradingSystemObservation withMatchingOffsets(
      TradingSystemObservation source, long committed, long visibleEnd) {
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(source.matchingFleet().partitions());
    final MatchingPartitionStatus first = partitions.getFirst();
    partitions.set(0, new MatchingPartitionStatus(
        first.partitionId(), first.ownerId(), first.state(), first.identity(),
        first.ownershipPermit(), first.recoveryComplete(), committed, visibleEnd,
        first.observedAt(), first.reason()));
    return new TradingSystemObservation(
        source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(), source.kafkaStatus());
  }

  @ParameterizedTest
  @EnumSource(RejectedSourceClose.class)
  void rejectedForeignJournalCannotReplaceTheOpenedRiskCloseTarget(
      RejectedSourceClose scenario) {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T05:29:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final RecordingClosePort closePort = new RecordingClosePort();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), closePort, clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "verified session").accepted()).isTrue();

    clock.advance(Duration.ofSeconds(1));
    final TradingSystemObservation foreign = withNewKafkaGeneration(
        withDifferentTradingSession(TradingSystemStatusFixtures.readyObservation(clock.instant())));
    final boolean conflict = scenario == RejectedSourceClose.INTEGRITY_CONFLICT;
    final TradingSystemStatus rejected = controller.report(conflict
        ? TradingSystemStatusFixtures.withKafkaEventIdentityConflict(foreign) : foreign);
    assertThat(rejected.readiness()).isEqualTo(conflict
        ? TradingReadiness.INTERRUPT_REQUIRED : TradingReadiness.PAUSE_REQUIRED);
    if (scenario == RejectedSourceClose.COLLECTION_LOSS) {
      controller.reportCollectionFailure();
    }
    if (scenario == RejectedSourceClose.SCHEDULED) {
      clock.advance(Duration.ofMinutes(2));
      controller.monitor();
    } else {
      controller.closeDay("operator", "close verified session");
    }
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.CLOSED);
    assertThat(closePort.sessionIds())
        .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
    assertThat(controller.status().tradingSystemStatus().identity())
        .contains(TradingSystemStatusFixtures.identity());
  }

  @Test
  void openedTradingSessionCannotBeReplacedOnTheSameJournal() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final RecordingClosePort closePort = new RecordingClosePort();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), closePort, clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "verified session").accepted()).isTrue();
    for (int index = 0; index < 3; index++) {
      clock.advance(Duration.ofSeconds(1));
      controller.report(withDifferentTradingSession(
          TradingSystemStatusFixtures.readyObservation(clock.instant())));
    }
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator", "foreign session").accepted()).isFalse();
    controller.closeDay("operator", "close verified session");
    assertThat(closePort.sessionIds())
        .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
  }

  @ParameterizedTest
  @EnumSource(ChangedTopic.class)
  void conflictingTopicGenerationAtTheSameSourceTimeIsUntrusted(ChangedTopic changedTopic) {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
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
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "initial source verified").accepted()).isTrue();

    clock.advance(Duration.ofSeconds(1));
    assertThat(controller.report(withChangedTopic(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), changedTopic)).readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    controller.reportCollectionFailure();
    for (int index = 0; index < 3; index++) {
      clock.advance(Duration.ofSeconds(1));
      assertThat(controller.report(withChangedTopic(
          TradingSystemStatusFixtures.readyObservation(clock.instant()), changedTopic)).readiness())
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
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator", "original journal restored").accepted()).isTrue();
  }

  @Test
  void regressedCaughtUpKafkaBoundaryCannotKeepGatewayOpen() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "initial source verified").accepted()).isTrue();

    clock.advance(Duration.ofSeconds(1));
    controller.report(withMatchingOffsets(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    clock.advance(Duration.ofSeconds(1));
    final TradingSystemStatus regressed = controller.report(
        TradingSystemStatusFixtures.readyObservation(clock.instant()));

    assertThat(regressed.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator", "regressed boundary").accepted()).isFalse();

    for (int index = 0; index < 3; index++) {
      clock.advance(Duration.ofSeconds(1));
      assertThat(controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()))
          .readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    }
    for (int index = 0; index < 3; index++) {
      clock.advance(Duration.ofSeconds(1));
      controller.report(withMatchingOffsets(
          TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
      if (index < 2) {
        assertThat(controller.open("operator", "incomplete recovery").accepted()).isFalse();
      }
    }
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator", "three recovered boundaries").accepted()).isTrue();
  }

  @Test
  void regressedBoundaryCannotReleaseStickyQuarantine() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    controller.open("operator", "initial source verified");
    clock.advance(Duration.ofSeconds(1));
    controller.report(withMatchingOffsets(
        TradingSystemStatusFixtures.readyObservation(clock.instant()), 503, 503));
    controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
    clock.advance(Duration.ofSeconds(1));
    final TradingSystemStatus status = controller.report(
        TradingSystemStatusFixtures.readyObservation(clock.instant()));
    assertThat(status.readiness()).isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
    assertThat(controller.open("operator", "regressed recovery").accepted()).isFalse();
  }

  @Test
  void hardIntegrityConflictAfterReopenMustInterruptDespiteOneReusedSourceTimestamp() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "initial open").accepted()).isTrue();

    clock.advance(Duration.ofSeconds(1));
    controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
    clock.advance(Duration.ofSeconds(1));
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "new source recovery").accepted()).isTrue();
    final TradingSystemObservation previous =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    clock.advance(Duration.ofSeconds(1));
    final TradingSystemObservation fresh =
        TradingSystemStatusFixtures.readyObservation(clock.instant());
    final TradingSystemObservation partialTimestampAdvance = new TradingSystemObservation(
        previous.riskStatus(), fresh.matchingFleet(),
        fresh.criticalConsumers(), fresh.kafkaStatus());
    final TradingSystemObservation confirmedConflict =
        TradingSystemStatusFixtures.withKafkaEventIdentityConflict(partialTimestampAdvance);

    assertThat(controller.report(confirmedConflict).readiness())
        .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
  }

  @Test
  void reopenedHealthySessionDoesNotPauseOnOneStillValidRepeatedCollection() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "initial open").accepted()).isTrue();

    clock.advance(Duration.ofSeconds(1));
    controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
    clock.advance(Duration.ofSeconds(1));
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "fresh recovery").accepted()).isTrue();
    final TradingSystemObservation recentlyFresh =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(recentlyFresh);

    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
  }

  @Test
  void rejectedPreQuarantineReplayRemainsPausedInStatusUntilFreshCollection() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, new TestAuditStore(), clock);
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
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.status().tradingSystemStatus().reasons())
        .containsExactlyElementsOf(rejected.reasons());

    clock.advance(Duration.ofSeconds(1));
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator", "one fresh sample").accepted()).isFalse();
  }

  @Test
  void oldReadyObservationsCannotClearDurableQuarantineAfterInterruption() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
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
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);

    clock.advance(Duration.ofSeconds(1));
    final TradingSystemObservation freshReady =
        TradingSystemStatusFixtures.readyObservation(clock.instant());
    controller.report(freshReady);
    controller.report(oldReady);
    controller.report(oldReady);
    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(controller.open("operator", "interleaved old evidence").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);

    clock.advance(Duration.ofSeconds(1));
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator", "fresh verified recovery").accepted()).isTrue();
    final var reopenedReady = TradingSystemStatusFixtures.readyObservation(clock.instant());
    controller.report(reopenedReady);
    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);

    clock.advance(Duration.ofSeconds(1));
    final var next = TradingSystemStatusFixtures.readyObservation(clock.instant());
    final var partial = new TradingSystemObservation(reopenedReady.riskStatus(),
        next.matchingFleet(), next.criticalConsumers(), next.kafkaStatus());
    assertThat(controller.report(
        TradingSystemStatusFixtures.withKafkaEventIdentityConflict(partial))
        .readiness()).isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
    final var preQuarantine = new TradingSystemObservation(oldReady.riskStatus(),
        next.matchingFleet(), next.criticalConsumers(), next.kafkaStatus());
    assertThat(controller.report(
        TradingSystemStatusFixtures.withKafkaEventIdentityConflict(preQuarantine)).readiness())
        .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    assertThat(controller.status().tradingSystemStatus().readiness())
        .isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
  }

  @Test
  void quarantineRecoveryRejectsOldIndividualMatchingOwnerObservation() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, new TestAuditStore(), clock);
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
    partitions.set(4, new MatchingPartitionStatus(
        owner.partitionId(), owner.ownerId(), owner.state(), owner.identity(),
        owner.ownershipPermit(), owner.recoveryComplete(), owner.committedOffset(),
        owner.endOffset(), oldReady.matchingFleet().partitions().get(4).observedAt(),
        owner.reason()));
    final TradingSystemObservation inconsistent = new TradingSystemObservation(
        fresh.riskStatus(), new MatchingFleetStatus(partitions, fresh.matchingFleet().observedAt()),
        fresh.criticalConsumers(), fresh.kafkaStatus());

    controller.report(inconsistent);
    controller.report(inconsistent);
    controller.report(inconsistent);
    assertThat(controller.open("operator", "owner-4 old observation").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
  }

  @Test
  void statusSilenceAutomaticallyPausesAnOpenGateway() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    controller.open("operator-1", "open");
    clock.advance(Duration.ofSeconds(6));

    assertThat(controller.monitor().readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
  }

  @Test
  void stalePauseRequiresThreeNewHealthyObservationsBeforeReopen() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    reportThreeFreshReady(controller, clock);
    assertThat(controller.open("operator-1", "open").accepted()).isTrue();
    clock.advance(Duration.ofSeconds(6));
    controller.monitor();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);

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
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator-1", "third recovery observation").accepted()).isTrue();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
  }

  @Test
  void expiredPreOpenObservationsDoNotCountWithoutMonitorCycle() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(ready);
    clock.advance(Duration.ofSeconds(1));
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    clock.advance(Duration.ofSeconds(6));

    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    assertThat(controller.open("operator-1", "first fresh observation").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.PRE_OPEN);

    clock.advance(Duration.ofSeconds(1));
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    assertThat(controller.open("operator-1", "second fresh observation").accepted()).isFalse();

    clock.advance(Duration.ofSeconds(1));
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    assertThat(controller.open("operator-1", "third fresh observation").accepted()).isTrue();
  }

  @Test
  void observationsAtTheFreshnessBoundaryStillQualify() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(ready);
    clock.advance(Duration.ofSeconds(1));
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    clock.advance(Duration.ofSeconds(5));
    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));

    assertThat(controller.open("operator-1", "freshness boundary review").accepted()).isTrue();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
  }

  @Test
  void configuredSessionEndClosesAdmissionAndRequestsRiskClosure() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T05:29:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final RecordingClosePort closePort = new RecordingClosePort();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), closePort, clock);
    reportThreeFreshReady(controller, clock);
    controller.open("operator-1", "open");
    clock.advance(Duration.ofMinutes(2));

    controller.monitor();

    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.CLOSED);
    assertThat(closePort.sessionIds())
        .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
    assertThat(controller.open("operator-1", "late open").accepted()).isFalse();
    assertThat(closePort.sessionIds()).hasSize(1);
  }

  @Test
  void restartAfterSessionEndClosesWithoutExplicitOpen() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T05:31:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final RecordingClosePort closePort = new RecordingClosePort();
    final GatewayOperationalController restarted =
        controller(gate, new TestAuditStore(), closePort, clock);

    restarted.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));

    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.CLOSED);
    assertThat(closePort.sessionIds())
        .containsExactly(TradingSystemStatusFixtures.identity().tradingSessionId());
    assertThat(restarted.open("operator-1", "late restart").accepted()).isFalse();
  }

  @Test
  void closeWorkflowRetriesAfterTemporaryRiskFailure() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T05:29:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final FailOnceClosePort closePort = new FailOnceClosePort();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), closePort, clock);
    reportThreeFreshReady(controller, clock);
    controller.open("operator-1", "open");
    clock.advance(Duration.ofMinutes(2));

    controller.monitor();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.CLOSED);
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
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T05:31:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final FailOnceClosePort closePort = new FailOnceClosePort();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), closePort, clock);

    controller.report(TradingSystemStatusFixtures.readyObservation(clock.instant()));
    assertThat(closePort.attempts()).isEqualTo(1);

    clock.advance(Duration.ofSeconds(2));
    controller.status();
    assertThat(closePort.attempts()).isEqualTo(1);

    controller.monitor();
    assertThat(closePort.attempts()).isEqualTo(2);
  }

  @Test
  void explicitCloseStopsAdmissionBeforeRequestingRiskClosure() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final List<GatewayAdmissionGate.State> observedStates = new ArrayList<>();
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

    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.CLOSED);
    assertThat(observedStates).containsExactly(GatewayAdmissionGate.State.CLOSED);
  }

  private GatewayOperationalController controller(
      GatewayAdmissionGate gate, TestAuditStore auditStore, Clock clock) {
    return controller(gate, auditStore, tradingSessionId -> {}, clock);
  }

  private GatewayOperationalController controller(
      GatewayAdmissionGate gate,
      TestAuditStore auditStore,
      TradingSessionClosePort closePort,
      Clock clock) {
    return new GatewayOperationalController(
        gate,
        new TradingSystemStatusEvaluator(
            MatchingTopologyProfile.LOCAL_5_400,
            Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofSeconds(120)),
        new GatewayOperationalPolicy(
            3,
            Duration.ofSeconds(5),
            Duration.ofSeconds(30),
            Duration.ofSeconds(120),
            TAIPEI,
            LocalTime.of(13, 30),
            true),
        auditStore,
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

  private static TradingSystemObservation withReplacedOwner(
      TradingSystemObservation source, String newOwner) {
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(source.matchingFleet().partitions());
    final MatchingPartitionStatus first = partitions.getFirst();
    partitions.set(0, new MatchingPartitionStatus(
        first.partitionId(), newOwner, first.state(), first.identity(),
        first.ownershipPermit(), first.recoveryComplete(), first.committedOffset(),
        first.endOffset(), first.observedAt(), first.reason()));
    return new TradingSystemObservation(
        source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(), source.kafkaStatus());
  }

  private static TradingSystemObservation withNewKafkaGeneration(
      TradingSystemObservation source) {
    final KafkaStatus kafka = source.kafkaStatus();
    return new TradingSystemObservation(source.riskStatus(), source.matchingFleet(),
        source.criticalConsumers(), new KafkaStatus(
            kafka.state(), kafka.commandPartitionCount(), kafka.eventPartitionCount(),
            kafka.sameEventIdDifferentPayload(), kafka.observedAt(), kafka.reason(),
            "new-command-topic-id", "new-events-topic-id"));
  }

  private enum RejectedSourceClose {
    MANUAL, COLLECTION_LOSS, SCHEDULED, INTEGRITY_CONFLICT
  }

  private static TradingSystemObservation withDifferentTradingSession(
      TradingSystemObservation source) {
    final TradingIdentity original = source.riskStatus().identity();
    final TradingIdentity foreign = new TradingIdentity(
        "foreign-trading-session", original.artifactId(), original.artifactContentSha256(),
        original.commandSchemaVersion(), original.eventSchemaVersion(),
        original.matchingAlgorithmVersion(), original.matchingImageIdentity());
    final var partitions = source.matchingFleet().partitions().stream()
        .map(partition -> new MatchingPartitionStatus(
            partition.partitionId(), partition.ownerId(), partition.state(), foreign,
            partition.ownershipPermit(), partition.recoveryComplete(),
            partition.committedOffset(), partition.endOffset(), partition.observedAt(),
            partition.reason(), partition.nativeCapacity())).toList();
    return new TradingSystemObservation(
        new RiskStatus(source.riskStatus().state(), foreign,
            source.riskStatus().observedAt(), source.riskStatus().reason()),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(), source.kafkaStatus());
  }

  private enum ChangedTopic {
    COMMANDS,
    EVENTS
  }

  private static TradingSystemObservation withChangedTopic(
      TradingSystemObservation source, ChangedTopic changedTopic) {
    final KafkaStatus kafka = source.kafkaStatus();
    return new TradingSystemObservation(source.riskStatus(), source.matchingFleet(),
        source.criticalConsumers(), new KafkaStatus(
            kafka.state(), kafka.commandPartitionCount(), kafka.eventPartitionCount(),
            kafka.sameEventIdDifferentPayload(), kafka.observedAt(), kafka.reason(),
            changedTopic == ChangedTopic.COMMANDS ? "new-command-topic-id" : kafka.commandTopicId(),
            changedTopic == ChangedTopic.EVENTS ? "new-events-topic-id" : kafka.eventTopicId()));
  }

  private static final class TestAuditStore implements GatewayOperationAuditStore {
    private final List<GatewayOperationAudit> entries = new ArrayList<>();

    @Override
    public void append(GatewayOperationAudit audit) {
      entries.add(audit);
    }

    List<GatewayOperationAudit> entries() {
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
