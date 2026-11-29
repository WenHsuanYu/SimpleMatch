package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TradingSystemStatusEvaluatorTest {
  private static final Instant NOW = Instant.parse("2026-08-11T01:00:00Z");
  private final TradingSystemStatusEvaluator evaluator =
      new TradingSystemStatusEvaluator(
          MatchingTopologyProfile.STANDARD_15_150,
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
  void staleComponentStatusRequiresANewOrderPause() {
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
            7,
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
