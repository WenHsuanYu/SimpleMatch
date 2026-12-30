package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TradingSystemStatusEvaluatorTest {
  private static final Instant NOW = Instant.parse("2026-08-11T01:00:00Z");
  private final TradingSystemStatusEvaluator evaluator =
      new TradingSystemStatusEvaluator(
          MatchingTopologyProfile.FIVE_PARTITIONS,
          Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofSeconds(120));

  @ParameterizedTest
  @EnumSource(MatchingTopologyProfile.class)
  void exactProfileOwnerAndCriticalConsumerSetsPermitTrading(MatchingTopologyProfile profile) {
    final TradingSystemObservation observation =
        TradingSystemStatusFixtures.readyObservation(NOW, profile);
    final TradingSystemStatus status = evaluatorFor(profile).evaluate(observation, NOW);

    assertThat(observation.matchingFleet().partitions()).hasSize(profile.partitionCount());
    assertThat(observation.criticalConsumers())
        .allSatisfy(
            consumer -> assertThat(consumer.partitionProgress()).hasSize(profile.partitionCount()));
    assertThat(status.readiness()).isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
  }

  @ParameterizedTest
  @EnumSource(MatchingTopologyProfile.class)
  void missingCriticalProgressFailsClosedAtProfileBoundary(MatchingTopologyProfile profile) {
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(NOW, profile);
    final List<CriticalConsumerStatus> consumers = new ArrayList<>(ready.criticalConsumers());
    final CriticalConsumerStatus account = consumers.get(1);
    consumers.set(
        1,
        new CriticalConsumerStatus(
            account.component(),
            account.state(),
            account.partitionProgress().subList(0, profile.partitionCount() - 1),
            account.observedAt(),
            account.reason()));
    final TradingSystemObservation incomplete =
        new TradingSystemObservation(
            ready.riskStatus(), ready.matchingFleet(), consumers, ready.kafkaStatus());

    assertThat(evaluatorFor(profile).evaluate(incomplete, NOW).readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
  }

  private static TradingSystemStatusEvaluator evaluatorFor(MatchingTopologyProfile profile) {
    return new TradingSystemStatusEvaluator(
        profile, Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofSeconds(120));
  }

  @Test
  void zeroMarketActivityIsOpenEligibleWithoutAnOldestEventAge() {
    final TradingSystemStatus status =
        evaluator.evaluate(TradingSystemStatusFixtures.readyObservation(NOW), NOW);

    assertThat(status.readiness()).isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
    assertThat(status.reasons()).isEmpty();
    assertThat(status.warnings()).isEmpty();
  }

  @Test
  void matchingStallDeadlineUsesKafkaSampleStartRatherThanCollectionCompletion() {
    final var localEvaluator = new TradingSystemStatusEvaluator(
        MatchingTopologyProfile.FIVE_PARTITIONS, Duration.ofSeconds(8),
        Duration.ofSeconds(30), Duration.ofMinutes(2));
    final var matching = new MatchingSourceProgressHistory(5, Duration.ofSeconds(8));
    final var critical = new CriticalConsumerProgressHistory(5, Duration.ofSeconds(8));
    final var policy = GatewayBacklogPolicy.local();
    final var first = sampledBacklog(NOW, NOW.plusSeconds(3));
    matching.observe(first, NOW.plusSeconds(3));
    critical.observe(first.kafkaStatus().topology().eventTopicId(), first.criticalConsumers(),
        NOW.plusSeconds(3));
    final Instant secondCompleted = NOW.plusSeconds(7);
    final var second = sampledBacklog(NOW.plusSeconds(4), secondCompleted);
    matching.observe(second, secondCompleted);
    critical.observe(second.kafkaStatus().topology().eventTopicId(), second.criticalConsumers(),
        secondCompleted);

    assertThat(matching.snapshot(secondCompleted).partitions().getFirst()
        .backlog().firstObservedAt()).contains(NOW);
    assertThat(localEvaluator.evaluate(second, secondCompleted).readiness())
        .isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(localEvaluator.evaluateWhileOpen(
        second,
        secondCompleted,
        new TradingSystemStatusEvaluator.OpenProgressEvidence(
            matching.snapshot(secondCompleted), critical.snapshot(secondCompleted)),
        policy)
        .readiness()).isEqualTo(TradingReadiness.OPEN_ELIGIBLE);
    final Instant deadline = NOW.plusSeconds(8);
    final var expired = localEvaluator.evaluateWhileOpen(
        second,
        deadline,
        new TradingSystemStatusEvaluator.OpenProgressEvidence(
            matching.snapshot(deadline), critical.snapshot(deadline)),
        policy);
    assertThat(expired.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(expired.reasons()).containsExactly("MATCHING_PARTITION_0_BACKLOG_STALLED");
  }

  private static TradingSystemObservation sampledBacklog(Instant startedAt, Instant completedAt) {
    final var ready = TradingSystemStatusFixtures.readyObservation(completedAt);
    final var capacity = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 0, 0),
        new MatchingNativeCapacity.Ring(1048576, 0, 0), 0, 0, 819201);
    final var partitions = ready.matchingFleet().partitions().stream()
        .map(partition -> new MatchingPartitionStatus(
            partition.owner(),
            partition.state(),
            partition.identity(),
            new MatchingPartitionStatus.Progress(
                partition.progress().recoveryComplete(),
                500,
                partition.owner().partitionId() == 0 ? 505 : 500,
                Optional.of(capacity)),
            completedAt,
            partition.reason())).toList();
    final var kafka = ready.kafkaStatus();
    return new TradingSystemObservation(ready.riskStatus(),
        new MatchingFleetStatus(partitions, completedAt), ready.criticalConsumers(),
        new KafkaStatus(kafka.state(), kafka.topology(), false, startedAt, kafka.reason()));
  }

  @Test
  void staleComponentStatusRequiresNewOrderPause() {
    final TradingSystemStatus status =
        evaluator.evaluate(
            TradingSystemStatusFixtures.readyObservation(NOW.minusSeconds(6)), NOW);

    assertThat(status.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(status.reasons()).anyMatch(reason -> reason.contains("STALE"));
  }

  @Test
  void mismatchedMatchingArtifactInterruptsTheMarket() {
    final TradingSystemObservation observation =
        TradingSystemStatusFixtures.withMatchingIdentity(
            TradingSystemStatusFixtures.readyObservation(NOW),
            3,
            TradingSystemStatusFixtures.differentArtifactIdentity());

    final TradingSystemStatus status = evaluator.evaluate(observation, NOW);

    assertThat(status.readiness()).isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    assertThat(status.reasons()).anyMatch(reason -> reason.contains("IDENTITY_MISMATCH"));
  }

  @Test
  void criticalOldestEventWarnsThenPausesAtTheConfiguredThreshold() {
    final TradingSystemStatus warning =
        evaluator.evaluate(
            TradingSystemStatusFixtures.withCriticalOldestAge(
                TradingSystemStatusFixtures.readyObservation(NOW),
                CriticalConsumer.PERSISTENCE,
                3,
                Duration.ofSeconds(30)),
            NOW);
    final TradingSystemStatus pause =
        evaluator.evaluate(
            TradingSystemStatusFixtures.withCriticalOldestAge(
                TradingSystemStatusFixtures.readyObservation(NOW),
                CriticalConsumer.PERSISTENCE,
                3,
                Duration.ofMinutes(2)),
            NOW);

    assertThat(warning.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(warning.warnings()).isNotEmpty();
    assertThat(pause.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(pause.reasons()).anyMatch(reason -> reason.contains("OLDEST_EVENT"));
  }

  @Test
  void deterministicEventIdentityConflictInterruptsTheMarket() {
    final TradingSystemStatus status =
        evaluator.evaluate(
            TradingSystemStatusFixtures.withKafkaEventIdentityConflict(
                TradingSystemStatusFixtures.readyObservation(NOW)),
            NOW);

    assertThat(status.readiness()).isEqualTo(TradingReadiness.INTERRUPT_REQUIRED);
    assertThat(status.reasons()).anyMatch(reason -> reason.contains("EVENT_ID_PAYLOAD_CONFLICT"));
  }
}
