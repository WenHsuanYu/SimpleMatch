package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Source-bound progress diagnostics; these observations never grant admission. */
class MatchingSourceProgressHistoryTest {
  private static final Instant T0 = Instant.parse("2026-08-11T01:00:00Z");

  @Test
  void recordsFirstObservedBacklogAndActualDurableAdvanceWithoutTreatingIdleAsStall() {
    final var history = history();
    history.observe(observation(T0, 500, 500, "matching-0", "commands-v1"), T0);
    assertThat(history.snapshot(T0).trusted()).isTrue();
    assertThat(history.snapshot(T0).partitions()).hasSize(5);
    assertThat(history.snapshot(T0).partitions().getFirst().firstObservedBacklogAt()).isEmpty();

    final Instant t1 = T0.plusSeconds(1);
    history.observe(observation(t1, 500, 503, "matching-0", "commands-v1"), t1);
    var partition = history.snapshot(t1).partitions().getFirst();
    assertThat(partition.committedNext()).isEqualTo(500);
    assertThat(partition.committedVisibleEnd()).isEqualTo(503);
    assertThat(partition.firstObservedBacklogAt()).contains(t1);
    assertThat(partition.lastDurableAdvanceAt()).isEmpty();
    assertThat(partition.maximumObservedOffsetGap()).isEqualTo(3);

    final Instant t2 = t1.plusSeconds(1);
    history.observe(observation(t2, 501, 505, "matching-0", "commands-v1"), t2);
    partition = history.snapshot(t2).partitions().getFirst();
    assertThat(partition.firstObservedBacklogAt()).contains(t1);
    assertThat(partition.lastDurableAdvanceAt()).contains(t2);
    assertThat(partition.maximumObservedOffsetGap()).isEqualTo(4);

    final Instant t3 = t2.plusSeconds(1);
    history.observe(observation(t3, 505, 505, "matching-0", "commands-v1"), t3);
    partition = history.snapshot(t3).partitions().getFirst();
    assertThat(partition.firstObservedBacklogAt()).isEmpty();
    assertThat(partition.lastDurableAdvanceAt()).contains(t3);
    assertThat(partition.maximumObservedOffsetGap()).isEqualTo(4);
  }

  @Test
  void ownerOrTopicGenerationResetsTheObservationWindow() {
    final var history = history();
    history.observe(observation(T0, 500, 510, "owner-a", "commands-v1"), T0);
    final Instant t1 = T0.plusSeconds(1);
    history.observe(observation(t1, 500, 510, "owner-b", "commands-v1"), t1);
    assertThat(history.snapshot(t1).partitions().getFirst().firstObservedBacklogAt())
        .contains(t1);
    final Instant t2 = t1.plusSeconds(1);
    history.observe(observation(t2, 500, 510, "owner-b", "commands-v2"), t2);
    assertThat(history.snapshot(t2).partitions().getFirst().firstObservedBacklogAt())
        .contains(t2);
  }

  @Test
  void replayCrossedOffsetsAndStaleSourcesInvalidateRatherThanInventProgress() {
    final var history = history();
    history.observe(observation(T0, 500, 510, "matching-0", "commands-v1"), T0);
    history.observe(observation(T0, 500, 510, "matching-0", "commands-v1"),
        T0.plusSeconds(1));
    assertThat(history.snapshot(T0.plusSeconds(1)).partitions().getFirst().firstObservedBacklogAt())
        .contains(T0);

    history.observe(observation(T0.plusSeconds(2), 511, 510, "matching-0", "commands-v1"),
        T0.plusSeconds(2));
    assertThat(history.snapshot(T0.plusSeconds(2)).trusted()).isFalse();
    assertThat(history.snapshot(T0.plusSeconds(2)).partitions()).isEmpty();

    history.observe(observation(T0, 500, 510, "matching-0", "commands-v1"),
        T0.plusSeconds(8));
    assertThat(history.snapshot(T0.plusSeconds(8)).trusted()).isFalse();
  }

  @Test
  void sameOwnerDurableRegressionAndReplayedChangedOffsetRemainUntrusted() {
    final var history = history();
    history.observe(observation(T0, 503, 510, "matching-0", "commands-v1"), T0);
    history.observe(observation(T0.plusSeconds(1), 502, 510, "matching-0", "commands-v1"),
        T0.plusSeconds(1));
    assertThat(history.snapshot(T0.plusSeconds(1)).trusted()).isFalse();

    history.observe(observation(T0.plusSeconds(2), 503, 510, "matching-0", "commands-v1"),
        T0.plusSeconds(2));
    history.observe(observation(T0.plusSeconds(2), 504, 510, "matching-0", "commands-v1"),
        T0.plusSeconds(3));
    assertThat(history.snapshot(T0.plusSeconds(3)).trusted()).isFalse();
  }

  @Test
  void repeatedOffsetRegressionCannotBecomeNewBaselineAfterInvalidation() {
    final var history = history();
    history.observe(observation(T0, 503, 510, "matching-0", "commands-v1"), T0);

    final Instant firstBad = T0.plusSeconds(1);
    history.observe(observation(firstBad, 502, 510, "matching-0", "commands-v1"), firstBad);
    assertThat(history.snapshot(firstBad).trusted()).isFalse();

    final Instant repeatedBad = T0.plusSeconds(2);
    history.observe(observation(repeatedBad, 502, 510, "matching-0", "commands-v1"),
        repeatedBad);
    assertThat(history.snapshot(repeatedBad).trusted()).isFalse();

    final Instant recovered = T0.plusSeconds(3);
    history.observe(observation(recovered, 504, 511, "matching-0", "commands-v1"), recovered);
    assertThat(history.snapshot(recovered).trusted()).isTrue();
    assertThat(history.snapshot(recovered).partitions().getFirst().firstObservedBacklogAt())
        .contains(recovered);
  }

  @Test
  void identicalFullSampleCannotRestoreTrustAfterCollectionFailure() {
    final var history = history();
    final TradingSystemObservation first =
        observation(T0, 503, 510, "owner-a", "commands-v1");
    history.observe(first, T0);
    history.invalidate();

    history.observe(first, T0.plusSeconds(1));
    assertThat(history.snapshot(T0.plusSeconds(1)).trusted()).isFalse();

    final Instant refreshed = T0.plusSeconds(2);
    history.observe(observation(refreshed, 503, 510, "owner-a", "commands-v1"),
        refreshed);
    assertThat(history.snapshot(refreshed).trusted()).isTrue();
    assertThat(history.snapshot(refreshed).partitions().getFirst().firstObservedBacklogAt())
        .contains(refreshed);
  }

  @Test
  void successorOwnerCannotReviveOlderStatusTimestamp() {
    final var history = history();
    history.observe(observation(T0, 503, 510, "owner-a", "commands-v1"), T0);
    final Instant next = T0.plusSeconds(1);
    final TradingSystemObservation candidate =
        observation(next, 503, 510, "owner-b", "commands-v1");
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(candidate.matchingFleet().partitions());
    final MatchingPartitionStatus successor = partitions.getFirst();
    partitions.set(0, new MatchingPartitionStatus(
        successor.partitionId(), successor.ownerId(), successor.state(), successor.identity(),
        successor.ownershipPermit(), successor.recoveryComplete(), successor.committedOffset(),
        successor.endOffset(), T0, successor.reason(), successor.nativeCapacity()));
    history.observe(new TradingSystemObservation(candidate.riskStatus(),
        new MatchingFleetStatus(partitions, next), candidate.criticalConsumers(),
        candidate.kafkaStatus()), next);

    assertThat(history.snapshot(next).trusted()).isFalse();
  }

  @Test
  void ownerReplacementResetsItsWindowButNotKafkaOffsetMonotonicity() {
    final var history = history();
    history.observe(observation(T0, 503, 510, "owner-a", "commands-v1"), T0);

    final Instant regressed = T0.plusSeconds(1);
    history.observe(observation(regressed, 502, 509, "owner-b", "commands-v1"), regressed);
    assertThat(history.snapshot(regressed).trusted()).isFalse();

    final Instant successor = T0.plusSeconds(2);
    history.observe(observation(successor, 503, 510, "owner-b", "commands-v1"), successor);
    assertThat(history.snapshot(successor).trusted()).isTrue();
    assertThat(history.snapshot(successor).partitions().getFirst().firstObservedBacklogAt())
        .contains(successor);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void tradingIdentityChangeCannotResetOffsetsOrReplayRiskTimestamp(boolean replayRisk) {
    final var history = history();
    history.observe(observation(T0, 503, 510, "owner-a", "commands-v1"), T0);
    final Instant next = T0.plusSeconds(1);
    final TradingSystemObservation changedSession =
        observation(next, replayRisk ? 503 : 502, replayRisk ? 510 : 509,
            "owner-a", "commands-v1");
    final TradingIdentity nextIdentity = TradingSystemStatusFixtures.differentArtifactIdentity();
    final List<MatchingPartitionStatus> partitions = changedSession.matchingFleet().partitions()
        .stream()
        .map(partition -> new MatchingPartitionStatus(
            partition.partitionId(), partition.ownerId(), partition.state(), nextIdentity,
            partition.ownershipPermit(), partition.recoveryComplete(), partition.committedOffset(),
            partition.endOffset(), partition.observedAt(), partition.reason(),
            partition.nativeCapacity()))
        .toList();
    history.observe(new TradingSystemObservation(
        new RiskStatus(OperationalComponentState.READY, nextIdentity,
            replayRisk ? T0 : next, "READY"),
        new MatchingFleetStatus(partitions, next), changedSession.criticalConsumers(),
        changedSession.kafkaStatus()), next);

    assertThat(history.snapshot(next).trusted()).isFalse();
  }

  @Test
  void equalKafkaTimestampCannotChangeEitherTopicGeneration() {
    final var initial = observation(T0, 503, 510, "owner-a", "commands-v1");
    final Instant next = T0.plusSeconds(1);
    final var fresh = observation(next, 503, 510, "owner-a", "commands-v1");
    for (var changed : List.of(observation(T0, 503, 510, "owner-a", "commands-v2"),
        withEventTopic(initial, "events-v2"))) {
      final var history = history();
      history.observe(initial, T0);
      history.observe(new TradingSystemObservation(fresh.riskStatus(), fresh.matchingFleet(),
          fresh.criticalConsumers(), changed.kafkaStatus()), next);
      assertThat(history.snapshot(next).trusted()).isFalse();
    }
  }

  @Test
  void changedEventTopicCannotReplayOlderRiskOrFleetEvidenceAfterInvalidation() {
    final Instant first = T0.plusSeconds(1);
    final Instant next = T0.plusSeconds(2);
    final TradingSystemObservation initial =
        observation(first, 503, 510, "owner-a", "commands-v1");
    final TradingSystemObservation rotated =
        withEventTopic(observation(next, 503, 510, "owner-a", "commands-v1"), "events-v2");

    final var riskHistory = history();
    riskHistory.observe(initial, first);
    riskHistory.invalidate();
    final RiskStatus risk = rotated.riskStatus();
    riskHistory.observe(new TradingSystemObservation(
        new RiskStatus(risk.state(), risk.identity(), T0, risk.reason()),
        rotated.matchingFleet(), rotated.criticalConsumers(), rotated.kafkaStatus()), next);
    assertThat(riskHistory.snapshot(next).trusted()).isFalse();

    final var fleetHistory = history();
    fleetHistory.observe(initial, first);
    fleetHistory.invalidate();
    fleetHistory.observe(new TradingSystemObservation(
        rotated.riskStatus(),
        new MatchingFleetStatus(rotated.matchingFleet().partitions(), T0),
        rotated.criticalConsumers(), rotated.kafkaStatus()), next);
    assertThat(fleetHistory.snapshot(next).trusted()).isFalse();
  }

  @Test
  void eventTopicReplacementCannotResetSameOwnerConfiguredCapacity() {
    final var history = history();
    final var pinned = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 3, 5),
        new MatchingNativeCapacity.Ring(1048576, 7, 9), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(T0, 503, 510, "owner-a", "commands-v1"), pinned), T0);
    final Instant next = T0.plusSeconds(1);
    final var altered = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(2048, 3, 5),
        pinned.outputRing(), 2, 11, 819201);
    final TradingSystemObservation changed = withFirstCapacity(
        observation(next, 503, 510, "owner-a", "commands-v1"), altered);

    history.observe(withEventTopic(changed, "events-v2"), next);

    assertThat(history.snapshot(next).trusted()).isFalse();
  }

  @Test
  void commandTopicReplacementCannotResetSameOwnerSourceTimestamp() {
    final var history = history();
    history.observe(observation(T0, 503, 510, "owner-a", "commands-v1"), T0);
    final Instant next = T0.plusSeconds(1);
    final TradingSystemObservation changed =
        observation(next, 1, 2, "owner-a", "commands-v2");
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(changed.matchingFleet().partitions());
    final MatchingPartitionStatus first = partitions.getFirst();
    partitions.set(0, new MatchingPartitionStatus(
        first.partitionId(), first.ownerId(), first.state(), first.identity(),
        first.ownershipPermit(), first.recoveryComplete(), first.committedOffset(),
        first.endOffset(), T0.minusMillis(1), first.reason(), first.nativeCapacity()));

    history.observe(new TradingSystemObservation(changed.riskStatus(),
        new MatchingFleetStatus(partitions, next), changed.criticalConsumers(),
        changed.kafkaStatus()), next);

    assertThat(history.snapshot(next).trusted()).isFalse();
  }

  private static TradingSystemObservation withEventTopic(
      TradingSystemObservation source, String eventTopicId) {
    final KafkaStatus kafka = source.kafkaStatus();
    return new TradingSystemObservation(source.riskStatus(), source.matchingFleet(),
        source.criticalConsumers(), new KafkaStatus(
            kafka.state(), kafka.commandPartitionCount(), kafka.eventPartitionCount(),
            kafka.sameEventIdDifferentPayload(), kafka.observedAt(), kafka.reason(),
            kafka.commandTopicId(), eventTopicId));
  }

  @Test
  void failedCollectionCannotEraseRiskTimestampHighWatermark() {
    final var history = history();
    final Instant first = T0.plusSeconds(1);
    history.observe(observation(first, 500, 502, "matching-0", "commands-v1"), first);
    history.invalidate();

    final Instant replayedAt = T0.plusSeconds(2);
    final TradingSystemObservation newer =
        observation(replayedAt, 500, 502, "matching-0", "commands-v1");
    final RiskStatus risk = newer.riskStatus();
    history.observe(new TradingSystemObservation(
        new RiskStatus(risk.state(), risk.identity(), T0, risk.reason()),
        newer.matchingFleet(), newer.criticalConsumers(), newer.kafkaStatus()), replayedAt);
    assertThat(history.snapshot(replayedAt).trusted()).isFalse();

    final Instant recovered = T0.plusSeconds(3);
    history.observe(observation(recovered, 501, 503, "matching-0", "commands-v1"), recovered);
    assertThat(history.snapshot(recovered).trusted()).isTrue();
  }

  @Test
  void readCommittedVisibleEndRegressionInvalidatesTheSourceWindow() {
    final var history = history();
    history.observe(observation(T0, 500, 510, "matching-0", "commands-v1"), T0);
    final Instant nextSample = T0.plusSeconds(1);

    history.observe(observation(nextSample, 500, 509, "matching-0", "commands-v1"),
        nextSample);

    assertThat(history.snapshot(nextSample).trusted()).isFalse();
    assertThat(history.snapshot(nextSample).partitions()).isEmpty();
  }

  @Test
  void newerOwnerTimestampCannotValidateOffsetsChangedUnderReplayedKafkaTime() {
    final var history = history();
    history.observe(observation(T0, 500, 510, "matching-0", "commands-v1"), T0);
    final Instant next = T0.plusSeconds(1);
    final TradingSystemObservation newer =
        observation(next, 501, 511, "matching-0", "commands-v1");
    final KafkaStatus kafka = newer.kafkaStatus();
    final TradingSystemObservation crossedTimes = new TradingSystemObservation(
        newer.riskStatus(), newer.matchingFleet(), newer.criticalConsumers(),
        new KafkaStatus(kafka.state(), kafka.commandPartitionCount(),
            kafka.eventPartitionCount(), kafka.sameEventIdDifferentPayload(),
            T0, kafka.reason(), kafka.commandTopicId(), kafka.eventTopicId()));

    history.observe(crossedTimes, next);

    assertThat(history.snapshot(next).trusted()).isFalse();
  }

  @Test
  void evidenceExpiresWithoutAnotherSourceCollection() {
    final var history = history();
    history.observe(observation(T0, 500, 505, "matching-0", "commands-v1"), T0);

    assertThat(history.snapshot(T0.plusSeconds(5)).trusted()).isTrue();
    assertThat(history.snapshot(T0.plusSeconds(6)).trusted()).isFalse();
    assertThat(history.snapshot(T0.plusSeconds(6)).partitions()).isEmpty();
  }

  @Test
  void expiredWindowCannotClaimContinuityAcrossUnobservedTime() {
    for (boolean readExpiredSnapshot : List.of(false, true)) {
      final var history = history();
      history.observe(observation(T0, 500, 510, "matching-0", "commands-v1"), T0);
      if (readExpiredSnapshot) {
        assertThat(history.snapshot(T0.plusSeconds(6)).trusted()).isFalse();
      }
      final Instant fresh = T0.plusSeconds(60);
      history.observe(observation(fresh, 501, 510, "matching-0", "commands-v1"), fresh);
      final var partition = history.snapshot(fresh).partitions().getFirst();
      assertThat(partition.firstObservedBacklogAt()).contains(fresh);
      assertThat(partition.lastDurableAdvanceAt()).isEmpty();
      assertThat(partition.maximumObservedOffsetGap()).isEqualTo(9);
    }
  }

  @Test
  void olderRiskEvidenceExpiresEvenWhenKafkaAndMatchingAreStillFresh() {
    final var history = history();
    final Instant observedAt = T0.plusSeconds(5);
    final TradingSystemObservation ready =
        observation(observedAt, 500, 505, "matching-0", "commands-v1");
    final RiskStatus risk = ready.riskStatus();
    final TradingSystemObservation mixedAge = new TradingSystemObservation(
        new RiskStatus(risk.state(), risk.identity(), T0, risk.reason()),
        ready.matchingFleet(), ready.criticalConsumers(), ready.kafkaStatus());

    history.observe(mixedAge, observedAt);

    assertThat(history.snapshot(observedAt).trusted()).isTrue();
    assertThat(history.snapshot(observedAt.plusSeconds(1)).trusted()).isFalse();
    assertThat(history.snapshot(observedAt.plusSeconds(1)).partitions()).isEmpty();
  }

  @Test
  void replayedRiskTimestampDoesNotExtendProgressWindow() {
    final var history = history();
    final Instant firstSample = T0.plusSeconds(1);
    final Instant secondSample = firstSample.plusSeconds(1);
    history.observe(observation(firstSample, 500, 505, "matching-0", "commands-v1"),
        firstSample);
    final TradingSystemObservation advanced =
        observation(secondSample, 501, 505, "matching-0", "commands-v1");
    final RiskStatus risk = advanced.riskStatus();
    final TradingSystemObservation replayedRisk = new TradingSystemObservation(
        new RiskStatus(risk.state(), risk.identity(), T0, risk.reason()),
        advanced.matchingFleet(), advanced.criticalConsumers(), advanced.kafkaStatus());

    history.observe(replayedRisk, secondSample);

    assertThat(history.snapshot(secondSample).trusted()).isFalse();
    assertThat(history.snapshot(secondSample).partitions()).isEmpty();
  }

  @Test
  void nativeCapacityFollowsFreshSourceAndChangedReplayedSampleInvalidatesHistory() {
    final var history = history();
    final var capacity = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 3, 5),
        new MatchingNativeCapacity.Ring(1048576, 7, 9), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(T0, 500, 502, "matching-0", "commands-v1"), capacity), T0);

    assertThat(history.snapshot(T0).partitions().getFirst().nativeCapacity())
        .contains(capacity);
    final Instant next = T0.plusSeconds(1);
    final var changed = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 4, 5),
        capacity.outputRing(), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(next, 501, 503, "matching-0", "commands-v1"), changed), next);
    assertThat(history.snapshot(next).partitions().getFirst().nativeCapacity())
        .contains(changed);

    final var conflicting = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 5, 5),
        capacity.outputRing(), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(next, 501, 503, "matching-0", "commands-v1"), conflicting), next);
    assertThat(history.snapshot(next).trusted()).isFalse();
  }

  @Test
  void sameOwnerCannotChangeConfiguredNativeCapacityWithoutNewIncarnation() {
    final var history = history();
    final var pinned = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 3, 5),
        new MatchingNativeCapacity.Ring(1048576, 7, 9), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(T0, 500, 502, "matching-0", "commands-v1"), pinned), T0);

    final Instant next = T0.plusSeconds(1);
    final var altered = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(2048, 3, 5),
        pinned.outputRing(), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(next, 501, 503, "matching-0", "commands-v1"), altered), next);

    assertThat(history.snapshot(next).trusted()).isFalse();
  }

  @Test
  void sameOwnerCannotRegressNativeHighWatermarkWithNewerStatus() {
    final var history = history();
    final var initial = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 3, 7),
        new MatchingNativeCapacity.Ring(1048576, 4, 9), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(T0, 500, 502, "owner-a", "commands-v1"), initial), T0);

    final Instant next = T0.plusSeconds(1);
    final var regressed = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 3, 6),
        initial.outputRing(), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(next, 501, 503, "owner-a", "commands-v1"), regressed), next);

    assertThat(history.snapshot(next).trusted()).isFalse();
  }

  @Test
  void eventTopicReplacementCannotResetOwnerHighWatermarkComparison() {
    final var history = history();
    final var initial = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 3, 7),
        new MatchingNativeCapacity.Ring(1048576, 4, 9), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(T0, 500, 502, "owner-a", "commands-v1"), initial), T0);
    history.invalidate();

    final Instant next = T0.plusSeconds(1);
    final var regressed = new MatchingNativeCapacity(
        initial.inputRing(),
        new MatchingNativeCapacity.Ring(1048576, 4, 8), 2, 11, 819201);
    history.observe(withEventTopic(withFirstCapacity(
        observation(next, 501, 503, "owner-a", "commands-v1"), regressed),
        "events-v2"), next);

    assertThat(history.snapshot(next).trusted()).isFalse();

    final Instant repeated = next.plusSeconds(1);
    history.observe(withFirstCapacity(
        observation(repeated, 501, 503, "owner-a", "commands-v1"), regressed), repeated);
    assertThat(history.snapshot(repeated).trusted()).isFalse();
  }

  @Test
  void replacementProcessMayStartWithLowerNativeHighWatermarks() {
    final var history = history();
    final var prior = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 7, 8),
        new MatchingNativeCapacity.Ring(1048576, 8, 9), 2, 11, 819201);
    history.observe(withFirstCapacity(
        observation(T0, 500, 502, "owner-a", "commands-v1"), prior), T0);

    final Instant replaced = T0.plusSeconds(1);
    final var freshProcess = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 0, 0),
        new MatchingNativeCapacity.Ring(1048576, 0, 0), 0, 0, 819201);
    history.observe(withFirstCapacity(
        observation(replaced, 500, 502, "owner-b", "commands-v1"), freshProcess), replaced);

    assertThat(history.snapshot(replaced).trusted()).isTrue();
    assertThat(history.snapshot(replaced).partitions().getFirst().nativeCapacity())
        .contains(freshProcess);
  }

  private static TradingSystemObservation withFirstCapacity(
      TradingSystemObservation source, MatchingNativeCapacity capacity) {
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(source.matchingFleet().partitions());
    final MatchingPartitionStatus first = partitions.getFirst();
    partitions.set(0, new MatchingPartitionStatus(
        first.partitionId(), first.ownerId(), first.state(), first.identity(),
        first.ownershipPermit(), first.recoveryComplete(), first.committedOffset(),
        first.endOffset(), first.observedAt(), first.reason(), Optional.of(capacity)));
    return new TradingSystemObservation(
        source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(), source.kafkaStatus());
  }

  private static MatchingSourceProgressHistory history() {
    return new MatchingSourceProgressHistory(5, Duration.ofSeconds(5));
  }

  private static TradingSystemObservation observation(
      Instant observedAt, long committed, long visibleEnd, String owner, String topicId) {
    final TradingSystemObservation ready = TradingSystemStatusFixtures.readyObservation(observedAt);
    final List<MatchingPartitionStatus> partitions =
        new ArrayList<>(ready.matchingFleet().partitions());
    final MatchingPartitionStatus first = partitions.getFirst();
    partitions.set(0, new MatchingPartitionStatus(
        first.partitionId(), owner, first.state(), first.identity(),
        first.ownershipPermit(), first.recoveryComplete(), committed, visibleEnd,
        observedAt, first.reason()));
    final KafkaStatus kafka = ready.kafkaStatus();
    return new TradingSystemObservation(
        ready.riskStatus(), new MatchingFleetStatus(partitions, observedAt),
        ready.criticalConsumers(), new KafkaStatus(
            kafka.state(), kafka.commandPartitionCount(), kafka.eventPartitionCount(),
            kafka.sameEventIdDifferentPayload(), observedAt, kafka.reason(),
            topicId, kafka.eventTopicId()));
  }
}
