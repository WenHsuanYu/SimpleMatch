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

class GatewayOperationalControllerTest {
  private static final ZoneId TAIPEI = ZoneId.of("Asia/Taipei");

  @Test
  void openingRequiresThreeConsecutiveFullyReadyObservations() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final TestAuditStore auditStore = new TestAuditStore();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, auditStore, clock);
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(ready);
    controller.report(ready);
    assertThat(controller.open("operator-1", "pre-open review").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.PRE_OPEN);

    controller.report(ready);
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

    controller.report(ready);
    controller.report(ready);
    controller.report(ready);
    assertThat(controller.open("operator-1", "open").accepted()).isTrue();

    controller.report(
        TradingSystemStatusFixtures.withMatchingState(
            ready, 4, OperationalComponentState.NOT_READY));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);

    controller.report(ready);
    controller.report(ready);
    controller.report(ready);
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator-1", "recovery verified").accepted()).isTrue();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
  }

  @Test
  void oldReadyObservationsCannotClearDurableQuarantineAfterInterruption() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller =
        controller(gate, new TestAuditStore(), clock);
    final TradingSystemObservation oldReady =
        TradingSystemStatusFixtures.readyObservation(clock.instant());
    for (int index = 0; index < 3; index++) {
      controller.report(oldReady);
    }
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
    assertThat(controller.open("operator", "interleaved old evidence").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);

    clock.advance(Duration.ofSeconds(1));
    final TradingSystemObservation requalified =
        TradingSystemStatusFixtures.readyObservation(clock.instant());
    for (int index = 0; index < 3; index++) {
      controller.report(requalified);
    }
    assertThat(controller.open("operator", "fresh verified recovery").accepted()).isTrue();
  }

  @Test
  void quarantineRecoveryRejectsOldIndividualMatchingOwnerObservation() {
    final AdjustableClock clock = new AdjustableClock(Instant.parse("2026-08-11T01:00:00Z"));
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, new TestAuditStore(), clock);
    final TradingSystemObservation oldReady =
        TradingSystemStatusFixtures.readyObservation(clock.instant());
    controller.report(oldReady);
    controller.report(oldReady);
    controller.report(oldReady);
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
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(ready);
    controller.report(ready);
    controller.report(ready);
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
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(ready);
    controller.report(ready);
    controller.report(ready);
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
    controller.report(ready);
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
    controller.report(ready);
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
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(ready);
    controller.report(ready);
    controller.report(ready);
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
    final TradingSystemObservation ready =
        TradingSystemStatusFixtures.readyObservation(clock.instant());

    controller.report(ready);
    controller.report(ready);
    controller.report(ready);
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
