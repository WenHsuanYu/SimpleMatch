package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import ch.qos.logback.core.read.ListAppender;
import com.simplematch.config.EnvironmentProperties;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.config.QuickFixGatewayOperationsConfiguration;
import com.simplematch.quickfixgateway.config.QuickFixGatewayOperationsProperties;
import com.simplematch.quickfixgateway.fix.GatewayAdmissionGate;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

class MatchingBacklogAdmissionTest {
  private static final Instant START = Instant.parse("2026-08-11T01:00:00Z");
  private static final MatchingNativeCapacity HEADROOM = new MatchingNativeCapacity(
      new MatchingNativeCapacity.Ring(1024, 0, 1),
      new MatchingNativeCapacity.Ring(1048576, 0, 2), 0, 0, 819201);

  @ParameterizedTest
  @ValueSource(longs = {500, 1000})
  void localWiredControllerKeepsProgressingBacklogOpen(long intervalMillis) {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    new ApplicationContextRunner()
        .withUserConfiguration(QuickFixGatewayOperationsConfiguration.class,
            OperationPropertiesConfiguration.class)
        .withPropertyValues("simplematch.matching.topology-profile=LOCAL_5_400",
            "simplematch.environment=local",
            "simplematch.quickfix-gateway.operations.stale-status-after=8s",
            "simplematch.quickfix-gateway.operations.monitor-enabled=false",
            "simplematch.quickfix-gateway.operations.automatic-close-enabled=false")
        .withBean(GatewayAdmissionGate.class, () -> gate)
        .withBean(Clock.class, () -> clock)
        .withBean(JdbcTemplate.class, () -> mock(JdbcTemplate.class))
        .withBean(TradingSessionClosePort.class, () -> session -> {})
        .run(context -> {
          final GatewayOperationalController controller =
              context.getBean(GatewayOperationalController.class);
          qualify(controller, clock, 500);
          final Instant firstStart = clock.instant();
          clock.advance(Duration.ofSeconds(3));
          controller.report(observation(clock.instant(), 500, 505, HEADROOM, firstStart));
          clock.advance(Duration.ofMillis(intervalMillis));
          final Instant secondStart = clock.instant();
          clock.advance(Duration.ofSeconds(3));
          controller.report(observation(clock.instant(), 502, 505, HEADROOM, secondStart));
          assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
          clock.advance(Duration.ofMillis(intervalMillis));
          final Instant thirdStart = clock.instant();
          clock.advance(Duration.ofSeconds(3));
          controller.report(observation(clock.instant(), 505, 505, HEADROOM, thirdStart));
          assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
        });
  }

  @Configuration(proxyBeanMethods = false)
  @EnableConfigurationProperties({QuickFixGatewayOperationsProperties.class,
      EnvironmentProperties.class})
  static class OperationPropertiesConfiguration {}

  @ParameterizedTest
  @ValueSource(strings = {"staging", "production"})
  void nonLocalWiringRetainsStrictCriticalConsumerLagPolicy(String environment) {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    new ApplicationContextRunner()
        .withUserConfiguration(QuickFixGatewayOperationsConfiguration.class,
            OperationPropertiesConfiguration.class)
        .withPropertyValues("simplematch.matching.topology-profile=LOCAL_5_400",
            "simplematch.environment=" + environment,
            "simplematch.quickfix-gateway.operations.monitor-enabled=false",
            "simplematch.quickfix-gateway.operations.automatic-close-enabled=false")
        .withBean(GatewayAdmissionGate.class, () -> gate)
        .withBean(Clock.class, () -> clock)
        .withBean(JdbcTemplate.class, () -> mock(JdbcTemplate.class))
        .withBean(TradingSessionClosePort.class, () -> session -> {})
        .run(context -> {
          final var controller = context.getBean(GatewayOperationalController.class);
          qualify(controller, clock, 500);
          final var lag = controller.report(withConsumerProgress(clock.instant(),
              CriticalConsumer.PERSISTENCE, 500, 501, Optional.empty()));
          assertThat(lag.reasons()).contains("CRITICAL_CONSUMER_PERSISTENCE_PARTITION_0_LAGGING");
          assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
        });
  }

  @ParameterizedTest
  @EnumSource(CriticalConsumer.class)
  void shortProgressingCriticalConsumerBacklogRemainsOpen(CriticalConsumer component) {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final List<GatewayOperationAudit> audits = new ArrayList<>();
    final var controller = controller(gate, clock, audits::add);
    qualify(controller, clock, 500);
    final var first = controller.report(withConsumerProgress(clock.instant(),
        component, 500, 501, Optional.empty()));
    assertThat(first.reasons()).isEmpty();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    clock.advance(Duration.ofSeconds(1));
    controller.report(withConsumerProgress(clock.instant(),
        component, 501, 502, Optional.empty()));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    clock.advance(Duration.ofSeconds(1));
    controller.report(withConsumerProgress(clock.instant(),
        component, 502, 502, Optional.empty()));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    assertThat(audits).extracting(GatewayOperationAudit::operation)
        .containsExactly(GatewayOperation.OPEN);
  }

  @Test
  void monitorPausesCriticalConsumerWithProgressButNoBoundedDrain() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final var controller = controller(gate, clock);
    qualify(controller, clock, 500);
    for (int index = 0; index < 3; index++) {
      controller.report(withConsumerProgress(clock.instant(),
          CriticalConsumer.ACCOUNT, 500 + index, 501 + index, Optional.empty()));
      assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
      clock.advance(Duration.ofSeconds(4));
    }
    final var stalled = controller.monitor();
    assertThat(stalled.reasons()).contains(
        "CRITICAL_CONSUMER_ACCOUNT_PARTITION_0_BACKLOG_DRAIN_WINDOW_EXCEEDED");
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
  }

  @Test
  void localOpenStillRequiresThreeCaughtUpCriticalConsumerObservations() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final var controller = controller(gate, clock);
    for (int index = 0; index < 3; index++) {
      controller.report(withConsumerProgress(clock.instant(),
          CriticalConsumer.QUICKFIX, 500, 501, Optional.empty()));
      clock.advance(Duration.ofSeconds(1));
    }
    assertThat(controller.open("operator", "still behind").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.PRE_OPEN);
    for (int index = 0; index < 3; index++) {
      controller.report(withConsumerProgress(clock.instant(),
          CriticalConsumer.QUICKFIX, 501, 501, Optional.empty()));
      clock.advance(Duration.ofSeconds(1));
    }
    assertThat(controller.open("operator", "fresh caught-up sources").accepted()).isTrue();
  }

  @ParameterizedTest
  @EnumSource(CriticalSourceFault.class)
  void localOpenRejectsUntrustedOrExpiredCriticalProgress(CriticalSourceFault fault) {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final var controller = controller(gate, clock);
    qualify(controller, clock, 500);
    final Instant first = clock.instant();
    controller.report(withConsumerProgress(first,
        CriticalConsumer.PERSISTENCE, 500, 501, Optional.empty()));
    clock.advance(Duration.ofSeconds(1));
    final var sample = switch (fault) {
      case CURSOR_REGRESSION -> withConsumerProgress(clock.instant(),
          CriticalConsumer.PERSISTENCE, 499, 501, Optional.empty());
      case WITNESS_REGRESSION -> withConsumerProgress(clock.instant(),
          CriticalConsumer.PERSISTENCE, 500, 500, Optional.empty());
      case CROSSED -> withConsumerProgress(clock.instant(),
          CriticalConsumer.PERSISTENCE, 502, 501, Optional.empty());
      case OLD_PENDING -> withConsumerProgress(clock.instant(),
          CriticalConsumer.PERSISTENCE, 500, 501, Optional.of(Duration.ofMinutes(2)));
      case REPLAY_CHANGED -> withConsumerProgress(first,
          CriticalConsumer.PERSISTENCE, 501, 501, Optional.empty());
    };
    final var rejected = controller.report(sample);
    assertThat(rejected.readiness()).isEqualTo(fault == CriticalSourceFault.CROSSED
        ? TradingReadiness.INTERRUPT_REQUIRED : TradingReadiness.PAUSE_REQUIRED);
    assertThat(rejected.reasons()).contains(switch (fault) {
      case CROSSED -> "CRITICAL_CONSUMER_PERSISTENCE_PARTITION_0_OFFSET_CONTRADICTION";
      case OLD_PENDING -> "CRITICAL_CONSUMER_PERSISTENCE_PARTITION_0_OLDEST_EVENT_EXCEEDED";
      default -> "CRITICAL_CONSUMER_SOURCE_PROGRESS_UNVERIFIED";
    });
    assertThat(gate.state()).isEqualTo(fault == CriticalSourceFault.CROSSED
        ? GatewayAdmissionGate.State.MARKET_INTERRUPTED
        : GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
  }

  private enum CriticalSourceFault {
    CURSOR_REGRESSION, WITNESS_REGRESSION, CROSSED, OLD_PENDING, REPLAY_CHANGED
  }

  private static TradingSystemObservation withConsumerProgress(Instant now,
      CriticalConsumer component, long committed, long end, Optional<Duration> age) {
    final var source = observation(now, 500, 500, HEADROOM);
    final var consumers = new ArrayList<>(source.criticalConsumers());
    for (int index = 0; index < consumers.size(); index++) {
      final var consumer = consumers.get(index);
      if (consumer.component() == component) {
        final var progress = new ArrayList<>(consumer.partitionProgress());
        progress.set(0, new ConsumerPartitionProgress(0, committed, end, age));
        consumers.set(index, new CriticalConsumerStatus(component, consumer.state(),
            progress, now, consumer.reason()));
      }
    }
    return new TradingSystemObservation(source.riskStatus(), source.matchingFleet(),
        consumers, source.kafkaStatus());
  }

  @Test
  void shortProgressingBacklogRemainsOpen() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    controller.report(observation(clock.instant(), 500, 505, HEADROOM));
    clock.advance(Duration.ofMillis(500));
    controller.report(observation(clock.instant(), 501, 505, HEADROOM));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
  }

  @Test
  void caughtUpReplacementPauseDoesNotCountTowardThreeFreshRecoveryReports() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);

    final var replaced = controller.report(withOwner(
        observation(clock.instant(), 500, 500, HEADROOM), "replacement-owner", true));
    assertThat(replaced.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
    assertThat(replaced.reasons()).contains("MATCHING_SOURCE_AUTHORITY_CHANGED");
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);

    for (int index = 0; index < 3; index++) {
      clock.advance(Duration.ofSeconds(1));
      controller.report(withOwner(observation(clock.instant(), 500, 500, HEADROOM),
          "replacement-owner", true));
      assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
      if (index < 2) {
        assertThat(controller.open("operator", "incomplete recovery").accepted()).isFalse();
      }
    }
    assertThat(controller.open("operator", "three fresh recovery reports").accepted()).isTrue();
  }

  @Test
  void criticalConsumerStallCannotBeErasedByLateCatchUp() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final var controller = controller(gate, clock);
    qualify(controller, clock, 500);
    controller.report(withConsumerProgress(clock.instant(),
        CriticalConsumer.PERSISTENCE, 500, 501, Optional.empty()));
    clock.advance(Duration.ofSeconds(4));
    controller.report(withConsumerProgress(clock.instant(),
        CriticalConsumer.PERSISTENCE, 500, 501, Optional.empty()));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    clock.advance(Duration.ofSeconds(4));
    final Logger logger =
        (Logger) LoggerFactory.getLogger(GatewayOperationalController.class);
    final ListAppender<ILoggingEvent> evidence = new ListAppender<>();
    evidence.start();
    logger.addAppender(evidence);
    try {
      final var late = controller.report(withConsumerProgress(clock.instant(),
          CriticalConsumer.PERSISTENCE, 501, 501, Optional.empty()));
      assertThat(late.reasons())
          .contains("CRITICAL_CONSUMER_PERSISTENCE_PARTITION_0_BACKLOG_STALLED");
      assertThat(evidence.list).extracting(ILoggingEvent::getFormattedMessage)
          .singleElement().asString()
          .contains("Gateway automatic protection evidence",
              "CRITICAL_CONSUMER_PERSISTENCE_PARTITION_0_BACKLOG_STALLED",
              "PERSISTENCE", "durableNext=500, visibleWitnessNext=501",
              "durableNext=501, visibleWitnessNext=501", "firstObservedAt=",
              "previous=", "reported=", clock.instant().toString());
    } finally {
      logger.detachAppender(evidence);
      evidence.stop();
    }
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator", "not yet qualified").accepted()).isFalse();
    for (int index = 0; index < 3; index++) {
      clock.advance(Duration.ofSeconds(1));
      controller.report(withConsumerProgress(clock.instant(),
          CriticalConsumer.PERSISTENCE, 501, 501, Optional.empty()));
      assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    }
    assertThat(controller.open("operator", "fresh caught-up sources").accepted()).isTrue();
  }

  @Test
  void blockedProtectionLogCannotDelayDurableQuarantine() throws Exception {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final var interrupted = new CountDownLatch(1);
    final var controller = controller(gate, clock, audit -> {
      if (audit.operation() == GatewayOperation.INTERRUPT_MARKET) {
        interrupted.countDown();
      }
    });
    qualify(controller, clock, 500);
    final var entered = new CountDownLatch(1);
    final var release = new CountDownLatch(1);
    final Logger logger = (Logger) LoggerFactory.getLogger(GatewayOperationalController.class);
    final var appender = new AppenderBase<ILoggingEvent>() {
      @Override
      protected void append(ILoggingEvent event) {
        entered.countDown();
        try {
          release.await();
        } catch (InterruptedException exception) {
          Thread.currentThread().interrupt();
        }
      }
    };
    appender.start();
    logger.addAppender(appender);
    try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
      final var pause = workers.submit(controller::reportCollectionFailure);
      try {
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
        final var quarantine = workers.submit(
            () -> controller.interruptForDurableQuarantine(CriticalConsumer.PERSISTENCE));
        assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
        release.countDown();
        quarantine.get(5, TimeUnit.SECONDS);
        pause.get(5, TimeUnit.SECONDS);
      } finally {
        release.countDown();
      }
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void replaySameMeasuredBrokerSamplesThroughStrictAndCandidateControllers(TestReporter reporter)
      throws IOException {
    final List<Sample> trace;
    try (InputStream input = Objects.requireNonNull(getClass().getResourceAsStream(
        "/matching/broker-progress.tsv"))) {
      trace = new String(input.readAllBytes(), StandardCharsets.UTF_8).lines()
          .map(Sample::parse).toList();
    }
    assertThat(trace).hasSize(191);
    final List<Sample> healthy = phase(trace, Set.of("healthy1", "healthy2"));
    final List<Sample> stall = phase(trace, Set.of("stall", "stall-recover"));
    final List<Sample> overload = phase(trace, Set.of("overload", "drain"));

    // In this nontransactional command journal, physical and committed-visible ends
    // were proved identical. Report A0/A1 separately even where they are equivalent.
    final Replay strictHealthy = replay(healthy, MatchingAdmissionAblationArm.A0, reporter);
    assertThat(replay(healthy, MatchingAdmissionAblationArm.A1, reporter)).isEqualTo(strictHealthy);
    final Replay progressHealthy = replay(healthy, MatchingAdmissionAblationArm.A2, reporter);
    final Replay boundedHealthy = replay(healthy, MatchingAdmissionAblationArm.A3, reporter);
    assertThat(strictHealthy.pauses()).isEqualTo(1);
    assertThat(progressHealthy.pauses()).isZero();
    assertThat(boundedHealthy.pauses()).isZero();
    assertThat(boundedHealthy.finalState()).isEqualTo(GatewayAdmissionGate.State.OPEN);

    final Replay strictStall = replay(stall, MatchingAdmissionAblationArm.A0, reporter);
    assertThat(replay(stall, MatchingAdmissionAblationArm.A1, reporter)).isEqualTo(strictStall);
    final Replay progressStall = replay(stall, MatchingAdmissionAblationArm.A2, reporter);
    final Replay boundedStall = replay(stall, MatchingAdmissionAblationArm.A3, reporter);
    assertThat(strictStall.pauses()).isEqualTo(1);
    assertThat(progressStall.pauses()).isEqualTo(1);
    assertThat(boundedStall.pauses()).isEqualTo(1);
    assertThat(boundedStall.reason()).endsWith("_BACKLOG_STALLED");
    assertThat(boundedStall.detectionMillis()).isBetween(0L, 3507L);

    final Replay strictOverload = replay(overload, MatchingAdmissionAblationArm.A0, reporter);
    assertThat(replay(overload, MatchingAdmissionAblationArm.A1, reporter))
        .isEqualTo(strictOverload);
    final Replay progressOverload = replay(overload, MatchingAdmissionAblationArm.A2, reporter);
    final Replay boundedOverload = replay(overload, MatchingAdmissionAblationArm.A3, reporter);
    assertThat(strictOverload.pauses()).isEqualTo(1);
    assertThat(progressOverload.pauses()).isEqualTo(1);
    assertThat(progressOverload.reason()).endsWith("_BACKLOG_DRAIN_WINDOW_EXCEEDED");
    assertThat(boundedOverload.pauses()).isEqualTo(1);
    assertThat(boundedOverload.reason()).endsWith("_BACKLOG_DRAIN_WINDOW_EXCEEDED");
    assertThat(boundedOverload.maximumGap()).isEqualTo(41L);
    assertThat(boundedOverload.finalState())
        .isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(boundedOverload.committedNext().getFirst()).isEqualTo(156L);
  }

  @Test
  void replayMeasuredFiveOwnerRf3Fleet(TestReporter reporter) throws IOException {
    final List<FleetSample> trace;
    try (InputStream input = Objects.requireNonNull(getClass().getResourceAsStream(
        "/matching/fleet-progress.tsv"))) {
      trace = new String(input.readAllBytes(), StandardCharsets.UTF_8).lines()
          .map(FleetSample::parse).toList();
    }
    assertThat(trace).hasSize(171);
    for (String phase : List.of("idle", "healthy1", "healthy2", "stall", "overload")) {
      final var observations = trace.stream().filter(sample -> sample.phase().equals(phase))
          .map(FleetSample::observation).toList();
      final Replay strict = replayObservations(observations, phase, MatchingAdmissionAblationArm.A0,
          reporter);
      assertThat(replayObservations(observations, phase, MatchingAdmissionAblationArm.A1, reporter))
          .isEqualTo(strict);
      final Replay progress = replayObservations(observations, phase,
          MatchingAdmissionAblationArm.A2, reporter);
      final Replay bounded = replayObservations(observations, phase,
          MatchingAdmissionAblationArm.A3, reporter);
      assertThat(strict.pauses()).isEqualTo(phase.equals("idle") ? 0 : 1);
      final boolean fault = Set.of("stall", "overload").contains(phase);
      assertThat(progress.pauses()).as(phase).isEqualTo(fault ? 1 : 0);
      assertThat(bounded).isEqualTo(progress);
      assertThat(bounded.finalState()).isEqualTo(fault
          ? GatewayAdmissionGate.State.NEW_ORDERS_PAUSED : GatewayAdmissionGate.State.OPEN);
      if (phase.equals("stall")) {
        assertThat(bounded.reason()).endsWith("_BACKLOG_STALLED");
        assertThat(bounded.detectionMillis()).isBetween(0L, 4006L);
      }
      if (phase.equals("overload")) {
        assertThat(bounded.reason()).isEqualTo("MATCHING_PARTITION_0_BACKLOG_STALLED");
        assertThat(bounded.detectionMillis()).isBetween(0L, 3524L);
        assertThat(bounded.maximumGap()).isEqualTo(41L);
        assertThat(bounded.committedNext()).containsExactly(116L, 156L, 156L, 156L, 156L);
      }
    }
  }

  @Test
  void freshIdleSamplesDoNotCreateBacklogDeadlines() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    for (int index = 0; index < 16; index++) {
      controller.report(observation(clock.instant(), 500, 500, HEADROOM));
      controller.monitor();
      assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
      clock.advance(Duration.ofSeconds(1));
    }
  }

  @Test
  void monitorDoesNotExtendStallBudgetByReplayingReadyEvidence() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    final TradingSystemObservation backlog = observation(clock.instant(), 500, 505, HEADROOM);
    controller.report(backlog);
    clock.advance(Duration.ofSeconds(4));
    controller.report(observation(clock.instant(), 500, 505, HEADROOM));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    clock.advance(Duration.ofSeconds(4));
    assertThat(controller.monitor().reasons()).contains("MATCHING_PARTITION_0_BACKLOG_STALLED");
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    clock.advance(Duration.ofMillis(1));
    controller.report(observation(clock.instant(), 505, 505, HEADROOM));
    assertThat(controller.open("operator", "only one new caught-up sample").accepted()).isFalse();
  }

  @Test
  void lateProgressCannotEraseExpiredStallWithoutMonitoring() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    controller.report(observation(clock.instant(), 500, 505, HEADROOM));
    clock.advance(Duration.ofSeconds(4));
    controller.report(observation(clock.instant(), 500, 505, HEADROOM));
    clock.advance(Duration.ofSeconds(4));
    controller.report(observation(clock.instant(), 501, 505, HEADROOM));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
  }

  @Test
  void lateCatchUpCannotEraseExpiredDrainWindowWithoutMonitoring() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    controller.report(observation(clock.instant(), 500, 505, HEADROOM));
    for (int index = 1; index <= 2; index++) {
      clock.advance(Duration.ofSeconds(4));
      controller.report(observation(clock.instant(), 500 + index, 505, HEADROOM));
      assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    }
    clock.advance(Duration.ofSeconds(4));
    controller.report(observation(clock.instant(), 505, 505, HEADROOM));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator", "late catch-up").accepted()).isFalse();
  }

  @Test
  void protectionLogBoundsMalformedReasonListWithoutChangingInterrupt() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    final var source = observation(clock.instant(), 500, 500, HEADROOM);
    final var partitions = new ArrayList<>(source.matchingFleet().partitions());
    for (int id = 1000; id < 1100; id++) {
      partitions.add(new MatchingPartitionStatus(id, "invalid-" + id,
          OperationalComponentState.READY, source.riskStatus().identity(), true, true,
          500, 500, clock.instant(), "INVALID", Optional.of(HEADROOM)));
    }
    final Logger logger = (Logger) LoggerFactory.getLogger(GatewayOperationalController.class);
    final ListAppender<ILoggingEvent> evidence = new ListAppender<>();
    evidence.start();
    logger.addAppender(evidence);
    try {
      final var status = controller.report(new TradingSystemObservation(source.riskStatus(),
          new MatchingFleetStatus(partitions, clock.instant()), source.criticalConsumers(),
          source.kafkaStatus()));
      assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
      assertThat(status.reasons().stream().filter(reason -> reason.endsWith("_OUT_OF_RANGE")))
          .hasSize(100);
      assertThat(status.reasons()).contains("MATCHING_PARTITION_1099_OUT_OF_RANGE");
      assertThat(evidence.list).extracting(ILoggingEvent::getFormattedMessage)
          .singleElement().asString().contains("reasonCount=" + status.reasons().size())
          .contains("MATCHING_PARTITION_1031_OUT_OF_RANGE")
          .doesNotContain("MATCHING_PARTITION_1032_OUT_OF_RANGE",
              "MATCHING_PARTITION_1099_OUT_OF_RANGE");
    } finally {
      logger.detachAppender(evidence);
      evidence.stop();
    }
  }

  @ParameterizedTest
  @EnumSource(NativePressure.class)
  void localPolicyPausesAtPhysicalExhaustion(NativePressure dimension) {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    controller.report(observation(clock.instant(), 500, 505, HEADROOM));
    clock.advance(Duration.ofMillis(1));
    final MatchingNativeCapacity below = dimension.capacity(-1);
    assertThat(below.hasHeadroom()).isTrue();
    controller.report(observation(clock.instant(), 501, 505, below));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    clock.advance(Duration.ofMillis(1));
    final MatchingNativeCapacity full = dimension.capacity(0);
    assertThat(full.hasHeadroom()).isFalse();
    assertThat(controller.report(observation(clock.instant(), 502, 505, full)).reasons())
        .contains("MATCHING_PARTITION_0_NATIVE_CAPACITY_SATURATED");
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
  }

  @Test
  void ablationEarlyPressureGuardDistinguishesA3FromA2() {
    final var pressure = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 8, 8), HEADROOM.outputRing(), 0, 0, 819201);
    assertThat(pressure.hasHeadroom()).isTrue();
    for (var arm : List.of(MatchingAdmissionAblationArm.A2, MatchingAdmissionAblationArm.A3)) {
      final MutableClock clock = new MutableClock();
      final GatewayAdmissionGate gate = new GatewayAdmissionGate();
      final var controller = controller(gate, clock, audit -> {}, arm.policy());
      qualify(controller, clock, 500);
      clock.advance(Duration.ofMillis(1));
      final var status = controller.report(observation(clock.instant(), 501, 505, pressure));
      if (arm == MatchingAdmissionAblationArm.A3) {
        assertThat(status.reasons())
            .contains("MATCHING_PARTITION_0_NATIVE_PRESSURE_LIMIT_EXCEEDED");
        assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
      } else {
        assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
      }
    }
  }

  @Test
  void pressureRecoveryRequiresFreshCaughtUpSamplesAndExplicitOpen() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    controller.report(observation(clock.instant(), 500, 505, HEADROOM));
    clock.advance(Duration.ofMillis(1));
    final MatchingNativeCapacity pressure = NativePressure.INPUT_RING.capacity(0);
    controller.report(observation(clock.instant(), 501, 505, pressure));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    for (int index = 0; index < 3; index++) {
      clock.advance(Duration.ofMillis(1));
      controller.report(observation(clock.instant(), 505, 505, pressure));
    }
    assertThat(controller.open("operator", "capacity still pressured").accepted()).isFalse();
    // The historical peak remains high; only current pressure has recovered.
    final var drained = new MatchingNativeCapacity(
        new MatchingNativeCapacity.Ring(1024, 0, 1024), HEADROOM.outputRing(), 0, 0, 819201);
    for (int index = 0; index < 3; index++) {
      clock.advance(Duration.ofMillis(1));
      controller.report(observation(clock.instant(), 505, 505, drained));
      assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
      if (index < 2) {
        assertThat(controller.open("operator", "insufficient new samples").accepted()).isFalse();
      }
    }
    assertThat(controller.open("operator", "recovered capacity").accepted()).isTrue();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
  }

  @Test
  void pressureLimitsBeyondOwnerCapacityCannotQualifyOpen() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final var policy = new GatewayBacklogPolicy(Duration.ofSeconds(2), Duration.ofSeconds(4),
        Optional.of(new GatewayBacklogPolicy.NativePressureLimits(1025, 16, 8, 16)));
    final var controller = controller(gate, clock, audit -> {}, Optional.of(policy));
    for (int index = 0; index < 3; index++) {
      final var status = controller.report(observation(clock.instant(), 500, 500, HEADROOM));
      assertThat(status.reasons()).contains("MATCHING_PARTITION_0_NATIVE_PRESSURE_LIMITS_INVALID");
      clock.advance(Duration.ofMillis(1));
    }
    assertThat(controller.open("operator", "invalid candidate limit").accepted()).isFalse();
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.PRE_OPEN);
  }

  private enum NativePressure {
    INPUT_RING, OUTPUT_RING, PENDING_INPUTS, PENDING_PUBLICATIONS;

    MatchingNativeCapacity capacity(int delta) {
      return switch (this) {
        case INPUT_RING -> new MatchingNativeCapacity(
            new MatchingNativeCapacity.Ring(1024, 1024 + delta, 1024 + delta),
            HEADROOM.outputRing(), 0, 0, 819201);
        case OUTPUT_RING -> new MatchingNativeCapacity(HEADROOM.inputRing(),
            new MatchingNativeCapacity.Ring(1048576, 1048576 + delta, 1048576 + delta),
            0, 0, 819201);
        case PENDING_INPUTS -> new MatchingNativeCapacity(
            HEADROOM.inputRing(), HEADROOM.outputRing(), 1024 + delta, 0, 819201);
        case PENDING_PUBLICATIONS -> new MatchingNativeCapacity(
            HEADROOM.inputRing(), HEADROOM.outputRing(), 0, 819201 + delta, 819201);
      };
    }
  }

  @Test
  void hardNativeCapacityExhaustionAndDurableConflictAreNeverRelaxed() {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    controller.report(observation(clock.instant(), 500, 505, HEADROOM));
    clock.advance(Duration.ofMillis(1));
    final MatchingNativeCapacity full = new MatchingNativeCapacity(
        HEADROOM.inputRing(), HEADROOM.outputRing(), 0, 819201, 819201);
    controller.report(observation(clock.instant(), 501, 505, full));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    clock.advance(Duration.ofMillis(1));
    controller.report(TradingSystemStatusFixtures.withKafkaEventIdentityConflict(
        observation(clock.instant(), 501, 505, HEADROOM)));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.MARKET_INTERRUPTED);
  }

  @ParameterizedTest
  @EnumSource(Fault.class)
  void localPolicyPreservesHardFaultProtection(Fault fault) {
    final MutableClock clock = new MutableClock();
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final GatewayOperationalController controller = controller(gate, clock);
    qualify(controller, clock, 500);
    controller.report(
        observation(clock.instant(), 500, fault == Fault.STALE ? 500 : 505, HEADROOM));
    assertThat(gate.state()).isEqualTo(GatewayAdmissionGate.State.OPEN);
    clock.advance(Duration.ofMillis(1));
    final TradingSystemObservation next = observation(clock.instant(), 501, 505, HEADROOM);
    switch (fault) {
      case INPUT_RING -> controller.report(observation(clock.instant(), 501, 505,
          new MatchingNativeCapacity(new MatchingNativeCapacity.Ring(1024, 1024, 1024),
              HEADROOM.outputRing(), 0, 0, 819201)));
      case OUTPUT_RING -> controller.report(observation(clock.instant(), 501, 505,
          new MatchingNativeCapacity(HEADROOM.inputRing(),
              new MatchingNativeCapacity.Ring(1048576, 1048576, 1048576), 0, 0, 819201)));
      case CROSS_OFFSETS -> controller.report(observation(clock.instant(), 506, 505, HEADROOM));
      case SOURCE_FAILURE -> controller.reportCollectionFailure();
      case STALE -> {
        clock.advance(Duration.ofSeconds(9));
        assertThat(controller.monitor().reasons()).contains("KAFKA_STATUS_STALE")
            .doesNotContain("MATCHING_PARTITION_0_BACKLOG_STALLED");
      }
      case LEASE_LOSS -> controller.report(withOwner(next, "matching-0", false));
      case OWNER_RESTART -> controller.report(withOwner(next, "replacement-owner", true));
      case FOREIGN_JOURNAL -> {
        final KafkaStatus kafka = next.kafkaStatus();
        controller.report(new TradingSystemObservation(next.riskStatus(), next.matchingFleet(),
            next.criticalConsumers(), new KafkaStatus(kafka.state(), kafka.commandPartitionCount(),
                kafka.eventPartitionCount(), false, clock.instant(), "READY", "foreign-command",
                "foreign-event")));
      }
      case MISSING_CAPACITY -> controller.report(
          observation(clock.instant(), 501, 505, null));
      case QUARANTINE -> controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
      case INTEGRITY -> controller.report(
          TradingSystemStatusFixtures.withKafkaEventIdentityConflict(next));
      default -> throw new AssertionError("Unhandled fault: " + fault);
    }
    assertThat(gate.state()).isEqualTo(
        fault == Fault.QUARANTINE || fault == Fault.INTEGRITY
            ? GatewayAdmissionGate.State.MARKET_INTERRUPTED
            : GatewayAdmissionGate.State.NEW_ORDERS_PAUSED);
    assertThat(controller.open("operator", "unqualified recovery").accepted()).isFalse();
  }

  private enum Fault {
    INPUT_RING, OUTPUT_RING, CROSS_OFFSETS, SOURCE_FAILURE, STALE,
    LEASE_LOSS, OWNER_RESTART, FOREIGN_JOURNAL, MISSING_CAPACITY, QUARANTINE, INTEGRITY
  }

  private static TradingSystemObservation withOwner(
      TradingSystemObservation source, String owner, boolean permit) {
    final var partitions = new ArrayList<>(source.matchingFleet().partitions());
    final var first = partitions.getFirst();
    partitions.set(0, new MatchingPartitionStatus(0, owner, first.state(), first.identity(),
        permit, first.recoveryComplete(), first.committedOffset(), first.endOffset(),
        first.observedAt(), first.reason(), first.nativeCapacity()));
    return new TradingSystemObservation(source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(), source.kafkaStatus());
  }

  private static GatewayOperationalController controller(
      GatewayAdmissionGate gate, Clock clock) {
    return controller(gate, clock, audit -> {});
  }

  private static GatewayOperationalController controller(
      GatewayAdmissionGate gate, Clock clock, GatewayOperationAuditStore auditStore) {
    return GatewayOperationalController.local(gate,
        new TradingSystemStatusEvaluator(MatchingTopologyProfile.LOCAL_5_400,
            Duration.ofSeconds(8), Duration.ofSeconds(30), Duration.ofMinutes(2)),
        new GatewayOperationalPolicy(3, Duration.ofSeconds(8), Duration.ofSeconds(30),
            Duration.ofMinutes(2), ZoneOffset.UTC, LocalTime.NOON, false),
        auditStore, session -> {}, clock);
  }

  private static GatewayOperationalController controller(
      GatewayAdmissionGate gate, Clock clock, GatewayOperationAuditStore auditStore,
      Optional<GatewayBacklogPolicy> policy) {
    return new GatewayOperationalController(gate,
        new TradingSystemStatusEvaluator(MatchingTopologyProfile.LOCAL_5_400,
            Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofMinutes(2)),
        new GatewayOperationalPolicy(3, Duration.ofSeconds(5), Duration.ofSeconds(30),
            Duration.ofMinutes(2), ZoneOffset.UTC, LocalTime.NOON, false),
        auditStore, session -> {}, clock, policy);
  }

  private static List<Sample> phase(List<Sample> trace, Set<String> phases) {
    return trace.stream().filter(sample -> phases.contains(sample.phase())).toList();
  }

  private static Replay replay(List<Sample> trace, MatchingAdmissionAblationArm arm,
      TestReporter reporter) {
    return replayObservations(trace.stream()
        .map(sample -> observation(sample.at(), sample.committed(), sample.end(),
            sample.capacity(), sample.startedAt())).toList(), trace.getFirst().phase(), arm,
        reporter);
  }

  private static Replay replayObservations(List<TradingSystemObservation> trace, String phase,
      MatchingAdmissionAblationArm arm, TestReporter reporter) {
    final var first = trace.getFirst();
    final MutableClock clock = new MutableClock();
    clock.now = first.kafkaStatus().observedAt().minusSeconds(3);
    final GatewayAdmissionGate gate = new GatewayAdmissionGate();
    final List<GatewayOperationAudit> audits = new ArrayList<>();
    final GatewayOperationalController controller =
        controller(gate, clock, audits::add, arm.policy());
    for (int index = 0; index < 3; index++) {
      controller.report(prequalification(first, clock.instant()));
      clock.advance(Duration.ofSeconds(1));
    }
    assertThat(controller.open("operator", "same replay prequalification").accepted()).isTrue();
    long maximumGap = 0;
    for (var sample : trace) {
      clock.now = sample.matchingFleet().observedAt();
      controller.report(sample);
      for (var partition : sample.matchingFleet().partitions()) {
        maximumGap = Math.max(maximumGap, partition.endOffset() - partition.committedOffset());
      }
    }
    final var pauses = audits.stream()
        .filter(audit -> audit.operation() == GatewayOperation.PAUSE_NEW_ORDERS).toList();
    final long detection = pauses.isEmpty() ? -1
        : Duration.between(first.matchingFleet().observedAt(), pauses.getFirst().recordedAt())
            .toMillis();
    final long pausedFor = pauses.isEmpty() ? 0
        : Duration.between(pauses.getFirst().recordedAt(),
            trace.getLast().matchingFleet().observedAt()).toMillis();
    final Replay result = new Replay(pauses.size(), detection, pausedFor,
        pauses.isEmpty() ? "" : pauses.getFirst().reason(), maximumGap,
        trace.getLast().matchingFleet().partitions().stream()
            .map(MatchingPartitionStatus::committedOffset).toList(), gate.state());
    // Report immutable replay results through the standard JUnit receipt.
    reporter.publishEntry(phase + " " + arm, result.toString());
    reporter.publishEntry(phase + " " + arm + " observed Native capacities",
        trace.stream().flatMap(sample -> sample.matchingFleet().partitions().stream())
            .map(MatchingPartitionStatus::nativeCapacity).distinct().toList().toString());
    return result;
  }

  private static TradingSystemObservation prequalification(
      TradingSystemObservation source, Instant now) {
    final var partitions = source.matchingFleet().partitions().stream()
        .map(partition -> new MatchingPartitionStatus(partition.partitionId(), partition.ownerId(),
            partition.state(), partition.identity(), true, true, partition.committedOffset(),
            partition.committedOffset(), now, "READY", partition.nativeCapacity())).toList();
    final var kafka = source.kafkaStatus();
    return new TradingSystemObservation(
        new RiskStatus(OperationalComponentState.READY, source.riskStatus().identity(),
            now, "READY"),
        new MatchingFleetStatus(partitions, now),
        TradingSystemStatusFixtures.readyObservation(now).criticalConsumers(),
        new KafkaStatus(kafka.state(), kafka.commandPartitionCount(), kafka.eventPartitionCount(),
            false, now, "READY", kafka.commandTopicId(), kafka.eventTopicId()));
  }

  private static void qualify(GatewayOperationalController controller, MutableClock clock,
      long position) {
    for (int index = 0; index < 3; index++) {
      controller.report(observation(clock.instant(), position, position, HEADROOM));
      clock.advance(Duration.ofSeconds(1));
    }
    assertThat(controller.open("operator", "verified initial sources").accepted()).isTrue();
  }

  private static TradingSystemObservation observation(Instant now, long committed, long end,
      MatchingNativeCapacity capacity) {
    return observation(now, committed, end, capacity, now);
  }

  private static TradingSystemObservation observation(Instant now, long committed, long end,
      MatchingNativeCapacity capacity, Instant kafkaStartedAt) {
    final TradingSystemObservation ready = TradingSystemStatusFixtures.readyObservation(now);
    final var partitions = new ArrayList<MatchingPartitionStatus>();
    for (MatchingPartitionStatus partition : ready.matchingFleet().partitions()) {
      partitions.add(new MatchingPartitionStatus(partition.partitionId(), partition.ownerId(),
          partition.state(), partition.identity(), true, true,
          partition.partitionId() == 0 ? committed : 500,
          partition.partitionId() == 0 ? end : 500, now, "READY",
          Optional.ofNullable(partition.partitionId() == 0 ? capacity : HEADROOM)));
    }
    final KafkaStatus kafka = ready.kafkaStatus();
    return new TradingSystemObservation(ready.riskStatus(),
        new MatchingFleetStatus(partitions, now), ready.criticalConsumers(), new KafkaStatus(
            kafka.state(), kafka.commandPartitionCount(), kafka.eventPartitionCount(),
            false, kafkaStartedAt, "READY", "AggviRUqSPm6lODoxpVX5g", "r1YLL5z2RauNoEe2RI4XnQ"));
  }

  private record Sample(String phase, Instant at, Instant startedAt, long committed,
      long end, MatchingNativeCapacity capacity) {
    static Sample parse(String line) {
      final String[] columns = line.split("\\t", -1);
      final Instant at = Instant.ofEpochMilli(Long.parseLong(columns[3]));
      return new Sample(columns[0], at,
          at.minusNanos(Long.parseLong(columns[16]) * 1000),
          Long.parseLong(columns[4]), Long.parseLong(columns[5]),
          new MatchingNativeCapacity(
              new MatchingNativeCapacity.Ring(Long.parseLong(columns[7]),
                  Long.parseLong(columns[6]), Long.parseLong(columns[8])),
              new MatchingNativeCapacity.Ring(Long.parseLong(columns[10]),
                  Long.parseLong(columns[9]), Long.parseLong(columns[11])),
              Long.parseLong(columns[12]), Long.parseLong(columns[13]),
              Long.parseLong(columns[14])));
    }
  }

  /** One reconstructed collection from five measured, non-atomic owner samples. */
  private record FleetSample(String phase, TradingSystemObservation observation) {
    private static final TradingIdentity IDENTITY = new TradingIdentity("2026-08-11-regular",
        "market-reference-2026-08-11",
        "7cd06c51691bcde248e606ed1adfaddc4bd10ece582a6803fd2f04155a032943",
        1, 1, "stable-least-loaded-v1", "sha256:" + "a".repeat(64));

    static FleetSample parse(String line) {
      final String[] columns = line.split("\\t", -1);
      if (columns.length != 58) {
        throw new IllegalArgumentException("Invalid five-owner sample");
      }
      final List<MatchingPartitionStatus> partitions = new ArrayList<>(5);
      Instant first = Instant.MAX;
      Instant last = Instant.MIN;
      for (int owner = 0; owner < 5; owner++) {
        final int base = 3 + 11 * owner;
        final Instant started = time(columns[base]);
        final Instant completed = time(columns[base + 1]);
        if (completed.isBefore(started)) {
          throw new IllegalArgumentException("Reversed measured source interval");
        }
        first = started.isBefore(first) ? started : first;
        last = completed.isAfter(last) ? completed : last;
        partitions.add(new MatchingPartitionStatus(owner,
            "matching-" + owner + ":calibration:" + "a".repeat(32),
            OperationalComponentState.READY, IDENTITY, true, true,
            Long.parseLong(columns[base + 2]), Long.parseLong(columns[base + 3]),
            completed, "READY", Optional.of(capacity(columns, base))));
      }
      return new FleetSample(columns[0], new TradingSystemObservation(
          new RiskStatus(OperationalComponentState.READY, IDENTITY, last, "READY"),
          new MatchingFleetStatus(partitions, last),
          TradingSystemStatusFixtures.readyObservation(last).criticalConsumers(),
          new KafkaStatus(OperationalComponentState.READY, 5, 5, false, first, "READY",
              "XmyHcWyZTXOZG3evd7Jqvg", "QFhdN63RTy6KrTOV8X9r6w")));
    }

    private static Instant time(String elapsedMillis) {
      return START.plusNanos(Math.round(Double.parseDouble(elapsedMillis) * 1_000_000));
    }

    private static MatchingNativeCapacity capacity(String[] values, int base) {
      return new MatchingNativeCapacity(
          new MatchingNativeCapacity.Ring(1024, Long.parseLong(values[base + 4]),
              Long.parseLong(values[base + 5])),
          new MatchingNativeCapacity.Ring(1048576, Long.parseLong(values[base + 6]),
              Long.parseLong(values[base + 7])),
          Long.parseLong(values[base + 8]), Long.parseLong(values[base + 9]), 819201);
    }
  }

  private record Replay(int pauses, long detectionMillis, long pausedMillis, String reason,
      long maximumGap, List<Long> committedNext, GatewayAdmissionGate.State finalState) {}

  private static final class MutableClock extends Clock {
    private Instant now = START;

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return Clock.fixed(now, zone);
    }

    @Override
    public Instant instant() {
      return now;
    }

    void advance(Duration duration) {
      now = now.plus(duration);
    }
  }
}
