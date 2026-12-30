package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.Mockito.mock;

import com.simplematch.config.EnvironmentProperties;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.quickfixgateway.config.GatewayOperationsConfiguration;
import com.simplematch.quickfixgateway.config.GatewayOperationsProperties;
import com.simplematch.quickfixgateway.fix.AdmissionGate;
import com.simplematch.quickfixgateway.fix.DailyFixSessionBoundary;
import com.simplematch.quickfixgateway.wal.DurableIntentReplayService;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

class MatchingBacklogAdmissionTest {
  private static final Instant START = Instant.parse("2026-08-11T01:00:00Z");
  private static final MatchingNativeCapacity HEADROOM = new MatchingNativeCapacity(
      new MatchingNativeCapacity.Ring(1024, 0, 1),
      new MatchingNativeCapacity.Ring(1048576, 0, 2), 0, 0, 819201);

  private MutableClock clock;
  private AdmissionGate gate;

  @BeforeEach
  void resetClockAndGate() {
    clock = new MutableClock();
    gate = new AdmissionGate();
  }

  @Nested
  class LocalBacklogPolicy {
    @ParameterizedTest
    @ValueSource(longs = {500, 1000})
    void keepsProgressingBacklogOpenWhenWiredForLocal(long intervalMillis) {
      operationsContextRunner("local")
          .withPropertyValues(
              "simplematch.quickfix-gateway.operations.admission.stale-status-after=8s")
          .run(context -> {
            final GatewayOperationalController controller =
                context.getBean(GatewayOperationalController.class);
            qualify(controller, clock, 500);
            final Instant firstStart = clock.instant();
            clock.advance(Duration.ofSeconds(3));
            controller.report(
                observation(clock.instant(), new OffsetRange(500, 505), HEADROOM, firstStart));
            clock.advance(Duration.ofMillis(intervalMillis));
            final Instant secondStart = clock.instant();
            clock.advance(Duration.ofSeconds(3));
            controller.report(
                observation(clock.instant(), new OffsetRange(502, 505), HEADROOM, secondStart));
            assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
            clock.advance(Duration.ofMillis(intervalMillis));
            final Instant thirdStart = clock.instant();
            clock.advance(Duration.ofSeconds(3));
            controller.report(
                observation(clock.instant(), new OffsetRange(505, 505), HEADROOM, thirdStart));
            assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
          });
    }

    @ParameterizedTest
    @EnumSource(CriticalConsumer.class)
    void keepsShortProgressingCriticalConsumerBacklogOpen(CriticalConsumer component) {
      final List<OperationAudit> audits = new ArrayList<>();
      final var controller = controller(gate, clock, audits::add);
      qualify(controller, clock, 500);
      final var first = controller.report(withConsumerProgress(
          clock.instant(), component, new ConsumerPartitionProgress(0, 500, 501, Optional.empty())));
      assertThat(first.reasons()).isEmpty();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      clock.advance(Duration.ofSeconds(1));
      controller.report(withConsumerProgress(
          clock.instant(), component, new ConsumerPartitionProgress(0, 501, 502, Optional.empty())));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      clock.advance(Duration.ofSeconds(1));
      controller.report(withConsumerProgress(
          clock.instant(), component, new ConsumerPartitionProgress(0, 502, 502, Optional.empty())));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      assertThat(audits).extracting(
              audit -> audit.command().operation(),
              audit -> audit.decision().gateState(),
              audit -> audit.decision().outcome())
          .containsExactly(
              tuple(GatewayOperation.OPEN, AdmissionGate.State.PRE_OPEN,
                  OperationOutcome.ACCEPTED),
              tuple(GatewayOperation.OPEN, AdmissionGate.State.OPEN,
                  OperationOutcome.ACCEPTED));
    }

    @Test
    void requiresThreeCaughtUpCriticalConsumerObservationsToOpen() {
      final var controller = controller(gate, clock);
      for (int index = 0; index < 3; index++) {
        controller.report(withConsumerProgress(
            clock.instant(),
            CriticalConsumer.QUICKFIX,
            new ConsumerPartitionProgress(0, 500, 501, Optional.empty())));
        clock.advance(Duration.ofSeconds(1));
      }
      assertThat(controller.open("operator", "still behind").accepted()).isFalse();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.PRE_OPEN);
      for (int index = 0; index < 3; index++) {
        controller.report(withConsumerProgress(
            clock.instant(),
            CriticalConsumer.QUICKFIX,
            new ConsumerPartitionProgress(0, 501, 501, Optional.empty())));
        clock.advance(Duration.ofSeconds(1));
      }
      assertThat(controller.open("operator", "fresh caught-up sources").accepted()).isTrue();
    }

    @ParameterizedTest
    @EnumSource(CriticalSourceFault.class)
    void rejectsUntrustedOrExpiredCriticalConsumerProgress(CriticalSourceFault fault) {
      final var controller = controller(gate, clock);
      qualify(controller, clock, 500);
      final Instant first = clock.instant();
      controller.report(withConsumerProgress(
          first,
          CriticalConsumer.PERSISTENCE,
          new ConsumerPartitionProgress(0, 500, 501, Optional.empty())));
      clock.advance(Duration.ofSeconds(1));
      final var sample = switch (fault) {
        case CURSOR_REGRESSION -> withConsumerProgress(
            clock.instant(),
            CriticalConsumer.PERSISTENCE,
            new ConsumerPartitionProgress(0, 499, 501, Optional.empty()));
        case WITNESS_REGRESSION -> withConsumerProgress(
            clock.instant(),
            CriticalConsumer.PERSISTENCE,
            new ConsumerPartitionProgress(0, 500, 500, Optional.empty()));
        case CROSSED -> withConsumerProgress(
            clock.instant(),
            CriticalConsumer.PERSISTENCE,
            new ConsumerPartitionProgress(0, 502, 501, Optional.empty()));
        case OLD_PENDING -> withConsumerProgress(
            clock.instant(),
            CriticalConsumer.PERSISTENCE,
            new ConsumerPartitionProgress(0, 500, 501, Optional.of(Duration.ofMinutes(2))));
        case REPLAY_CHANGED -> withConsumerProgress(
            first,
            CriticalConsumer.PERSISTENCE,
            new ConsumerPartitionProgress(0, 501, 501, Optional.empty()));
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
          ? AdmissionGate.State.MARKET_INTERRUPTED
          : AdmissionGate.State.NEW_ORDERS_PAUSED);
    }

    @Test
    void keepsHealthyReplacementOpenWithoutErasingExpiredReadiness() {
      final GatewayOperationalController controller = controller(gate, clock);
      qualify(controller, clock, 500);

      final var replaced = controller.report(withOwner(
          observation(clock.instant(), 500, 500, HEADROOM), "replacement-owner"));
      assertThat(replaced.isOpenEligible()).isTrue();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);

      // A fresh successor cannot erase expiry of the previous observation before monitoring.
      clock.advance(Duration.ofSeconds(9));
      final var expired = controller.report(withOwner(
          observation(clock.instant(), 500, 500, HEADROOM), "next-owner"));
      assertThat(expired.readiness()).isEqualTo(TradingReadiness.PAUSE_REQUIRED);
      assertThat(expired.reasons()).contains("KAFKA_STATUS_STALE");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);

      for (int index = 0; index < 3; index++) {
        clock.advance(Duration.ofSeconds(1));
        controller.report(withOwner(observation(clock.instant(), 500, 500, HEADROOM),
            "next-owner"));
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
        if (index < 2) {
          assertThat(controller.open("operator", "incomplete recovery").accepted()).isFalse();
        }
      }
      assertThat(controller.open("operator", "three fresh recovery reports").accepted()).isTrue();
    }
  }

  @Nested
  class NonLocalStrictPolicy {
    @ParameterizedTest
    @ValueSource(strings = {"staging", "production"})
    void pausesImmediatelyOnCriticalConsumerLag(String environment) {
      operationsContextRunner(environment).run(context -> {
        final var controller = context.getBean(GatewayOperationalController.class);
        qualify(controller, clock, 500);
        final var lag = controller.report(withConsumerProgress(
            clock.instant(),
            CriticalConsumer.PERSISTENCE,
            new ConsumerPartitionProgress(0, 500, 501, Optional.empty())));
        assertThat(lag.reasons()).contains("CRITICAL_CONSUMER_PERSISTENCE_PARTITION_0_LAGGING");
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      });
    }
  }

  @Nested
  class DrainAndStallDeadlines {
    private GatewayOperationalController controller;

    @BeforeEach
    void openQualifiedController() {
      controller = controller(gate, clock);
      qualify(controller, clock, 500);
    }

    @Test
    void pausesCriticalConsumerExceedingDrainWindow() {
      for (int index = 0; index < 3; index++) {
        controller.report(withConsumerProgress(
            clock.instant(),
            CriticalConsumer.ACCOUNT,
            new ConsumerPartitionProgress(0, 500 + index, 501 + index, Optional.empty())));
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
        clock.advance(Duration.ofSeconds(4));
      }
      final var stalled = controller.monitor();
      assertThat(stalled.reasons()).contains(
          "CRITICAL_CONSUMER_ACCOUNT_PARTITION_0_BACKLOG_DRAIN_WINDOW_EXCEEDED");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
    }

    @Test
    void refusesLateCatchUpAfterCriticalConsumerStall() {
      controller.report(withConsumerProgress(
          clock.instant(),
          CriticalConsumer.PERSISTENCE,
          new ConsumerPartitionProgress(0, 500, 501, Optional.empty())));
      clock.advance(Duration.ofSeconds(4));
      controller.report(withConsumerProgress(
          clock.instant(),
          CriticalConsumer.PERSISTENCE,
          new ConsumerPartitionProgress(0, 500, 501, Optional.empty())));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      clock.advance(Duration.ofSeconds(4));
      final Logger logger =
          (Logger) LogManager.getLogger(GatewayOperationalController.class);
      final List<String> messages = new CopyOnWriteArrayList<>();
      final AbstractAppender evidence = new AbstractAppender(
          "evidence-1", null, null, true, Property.EMPTY_ARRAY) {
        @Override
        public void append(LogEvent event) {
          messages.add(event.getMessage().getFormattedMessage());
        }
      };
      evidence.start();
      final Level previousLevel = logger.getLevel();
      Configurator.setLevel(logger.getName(), Level.ALL);
      logger.addAppender(evidence);
      try {
        final var late = controller.report(withConsumerProgress(
            clock.instant(),
            CriticalConsumer.PERSISTENCE,
            new ConsumerPartitionProgress(0, 501, 501, Optional.empty())));
        assertThat(late.reasons())
            .contains("CRITICAL_CONSUMER_PERSISTENCE_PARTITION_0_BACKLOG_STALLED");
        assertThat(messages)
            .singleElement().asString()
            .contains("Gateway automatic protection evidence",
                "CRITICAL_CONSUMER_PERSISTENCE_PARTITION_0_BACKLOG_STALLED",
                "PERSISTENCE", "durableNext=500, visibleWitnessNext=501",
                "durableNext=501, visibleWitnessNext=501", "firstObservedAt=",
                "previous=", "reported=", clock.instant().toString());
      } finally {
        logger.removeAppender(evidence);
        Configurator.setLevel(logger.getName(), previousLevel);
        evidence.stop();
      }
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator", "not yet qualified").accepted()).isFalse();
      for (int index = 0; index < 3; index++) {
        clock.advance(Duration.ofSeconds(1));
        controller.report(withConsumerProgress(
            clock.instant(),
            CriticalConsumer.PERSISTENCE,
            new ConsumerPartitionProgress(0, 501, 501, Optional.empty())));
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      }
      assertThat(controller.open("operator", "fresh caught-up sources").accepted()).isTrue();
    }

    @Test
    void avoidsCreatingBacklogDeadlinesForIdleSamples() {
      for (int index = 0; index < 16; index++) {
        controller.report(observation(clock.instant(), 500, 500, HEADROOM));
        controller.monitor();
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
        clock.advance(Duration.ofSeconds(1));
      }
    }

    @Test
    void preventsMonitorFromExtendingStallBudgetViaReplay() {
      final TradingSystemObservation backlog = observation(clock.instant(), 500, 505, HEADROOM);
      controller.report(backlog);
      clock.advance(Duration.ofSeconds(4));
      controller.report(observation(clock.instant(), 500, 505, HEADROOM));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      clock.advance(Duration.ofSeconds(4));
      assertThat(controller.monitor().reasons()).contains("MATCHING_PARTITION_0_BACKLOG_STALLED");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      clock.advance(Duration.ofMillis(1));
      controller.report(observation(clock.instant(), 505, 505, HEADROOM));
      assertThat(controller.open("operator", "only one new caught-up sample").accepted())
          .isFalse();
    }

    @Test
    void pausesWhenLateProgressArrivesAfterExpiredStall() {
      controller.report(observation(clock.instant(), 500, 505, HEADROOM));
      clock.advance(Duration.ofSeconds(4));
      controller.report(observation(clock.instant(), 500, 505, HEADROOM));
      clock.advance(Duration.ofSeconds(4));
      controller.report(observation(clock.instant(), 501, 505, HEADROOM));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
    }

    @Test
    void pausesWhenLateCatchUpArrivesAfterExpiredDrainWindow() {
      controller.report(observation(clock.instant(), 500, 505, HEADROOM));
      for (int index = 1; index <= 2; index++) {
        clock.advance(Duration.ofSeconds(4));
        controller.report(observation(clock.instant(), 500 + index, 505, HEADROOM));
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      }
      clock.advance(Duration.ofSeconds(4));
      controller.report(observation(clock.instant(), 505, 505, HEADROOM));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator", "late catch-up").accepted()).isFalse();
    }
  }

  @Nested
  class QuarantineAndProtectionLog {
    @Test
    void isolatesDurableQuarantineFromBlockedProtectionLog() throws Exception {
      final var interrupted = new CountDownLatch(1);
      final var controller = controller(gate, clock, audit -> {
        if (audit.command().operation() == GatewayOperation.INTERRUPT_MARKET) {
          interrupted.countDown();
        }
      });
      qualify(controller, clock, 500);
      final var entered = new CountDownLatch(1);
      final var release = new CountDownLatch(1);
      final Logger logger = (Logger) LogManager.getLogger(GatewayOperationalController.class);
      final var appender = new AbstractAppender(
          "blocking-evidence", null, null, true, Property.EMPTY_ARRAY) {
        @Override
        public void append(LogEvent event) {
          entered.countDown();
          try {
            release.await();
          } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
          }
        }
      };
      appender.start();
      final Level previousLevel = logger.getLevel();
      Configurator.setLevel(logger.getName(), Level.ALL);
      logger.addAppender(appender);
      try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
        final var pause = workers.submit(() -> controller.report(
            TradingSystemStatusFixtures.withMatchingState(
                observation(clock.instant(), 500, 500, HEADROOM), 0,
                OperationalComponentState.NOT_READY)));
        try {
          assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
          assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
          final var quarantine = workers.submit(
              () -> controller.interruptForDurableQuarantine(CriticalConsumer.PERSISTENCE));
          assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
          assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
          release.countDown();
          quarantine.get(5, TimeUnit.SECONDS);
          pause.get(5, TimeUnit.SECONDS);
        } finally {
          release.countDown();
        }
      } finally {
        logger.removeAppender(appender);
        Configurator.setLevel(logger.getName(), previousLevel);
        appender.stop();
      }
    }

    @Test
    void boundsMalformedReasonListInProtectionLogWithoutChangingInterrupt() {
      final GatewayOperationalController controller = controller(gate, clock);
      qualify(controller, clock, 500);
      final var source = observation(clock.instant(), 500, 500, HEADROOM);
      final var partitions = new ArrayList<>(source.matchingFleet().partitions());
      for (int id = 1000; id < 1100; id++) {
        partitions.add(new MatchingPartitionStatus(
            new MatchingPartitionStatus.OwnerRef(id, "invalid-" + id),
            OperationalComponentState.READY,
            source.riskStatus().identity(),
            new MatchingPartitionStatus.Progress(true, 500, 500, Optional.of(HEADROOM)),
            clock.instant(),
            "INVALID"));
      }
      final Logger logger = (Logger) LogManager.getLogger(GatewayOperationalController.class);
      final List<String> messages = new CopyOnWriteArrayList<>();
      final AbstractAppender evidence = new AbstractAppender(
          "evidence-2", null, null, true, Property.EMPTY_ARRAY) {
        @Override
        public void append(LogEvent event) {
          messages.add(event.getMessage().getFormattedMessage());
        }
      };
      evidence.start();
      final Level previousLevel = logger.getLevel();
      Configurator.setLevel(logger.getName(), Level.ALL);
      logger.addAppender(evidence);
      try {
        final var status = controller.report(new TradingSystemObservation(source.riskStatus(),
            new MatchingFleetStatus(partitions, clock.instant()), source.criticalConsumers(),
            source.kafkaStatus()));
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
        assertThat(status.reasons().stream().filter(reason -> reason.endsWith("_OUT_OF_RANGE")))
            .hasSize(100);
        assertThat(status.reasons()).contains("MATCHING_PARTITION_1099_OUT_OF_RANGE");
        assertThat(messages)
            .singleElement().asString().contains("reasonCount=" + status.reasons().size())
            .contains("MATCHING_PARTITION_1031_OUT_OF_RANGE")
            .doesNotContain("MATCHING_PARTITION_1032_OUT_OF_RANGE",
                "MATCHING_PARTITION_1099_OUT_OF_RANGE");
      } finally {
        logger.removeAppender(evidence);
        Configurator.setLevel(logger.getName(), previousLevel);
        evidence.stop();
      }
    }
  }

  @Nested
  class NativeCapacityExhaustionAndFaults {
    private GatewayOperationalController controller;

    @BeforeEach
    void openQualifiedController() {
      controller = controller(gate, clock);
      qualify(controller, clock, 500);
    }

    @ParameterizedTest
    @EnumSource(NativePressure.class)
    void pausesAtPhysicalExhaustionAcrossEveryDimension(NativePressure dimension) {
      controller.report(observation(clock.instant(), 500, 505, HEADROOM));
      clock.advance(Duration.ofMillis(1));
      final MatchingNativeCapacity below = dimension.capacity(-1);
      assertThat(below.hasHeadroom()).isTrue();
      controller.report(observation(clock.instant(), 501, 505, below));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      clock.advance(Duration.ofMillis(1));
      final MatchingNativeCapacity full = dimension.capacity(0);
      assertThat(full.hasHeadroom()).isFalse();
      assertThat(controller.report(observation(clock.instant(), 502, 505, full)).reasons())
          .contains("MATCHING_PARTITION_0_NATIVE_CAPACITY_SATURATED");
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
    }

    @Test
    void requiresFreshCaughtUpSamplesAndExplicitOpenAfterPressureRecovery() {
      controller.report(observation(clock.instant(), 500, 505, HEADROOM));
      clock.advance(Duration.ofMillis(1));
      final MatchingNativeCapacity pressure = NativePressure.INPUT_RING.capacity(0);
      controller.report(observation(clock.instant(), 501, 505, pressure));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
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
        assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
        if (index < 2) {
          assertThat(controller.open("operator", "insufficient new samples").accepted()).isFalse();
        }
      }
      assertThat(controller.open("operator", "recovered capacity").accepted()).isTrue();
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
    }

    @Test
    void enforcesHardExhaustionAndEscalatesOnDurableConflict() {
      controller.report(observation(clock.instant(), 500, 505, HEADROOM));
      clock.advance(Duration.ofMillis(1));
      final MatchingNativeCapacity full = new MatchingNativeCapacity(
          HEADROOM.inputRing(), HEADROOM.outputRing(), 0, 819201, 819201);
      controller.report(observation(clock.instant(), 501, 505, full));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.NEW_ORDERS_PAUSED);
      clock.advance(Duration.ofMillis(1));
      controller.report(TradingSystemStatusFixtures.withKafkaEventIdentityConflict(
          observation(clock.instant(), 501, 505, HEADROOM)));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.MARKET_INTERRUPTED);
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void preservesHardFaultProtection(Fault fault) {
      controller.report(
          observation(clock.instant(), 500, fault == Fault.STALE ? 500 : 505, HEADROOM));
      assertThat(gate.state()).isEqualTo(AdmissionGate.State.OPEN);
      clock.advance(Duration.ofMillis(1));
      final TradingSystemObservation next = observation(clock.instant(), 501, 505, HEADROOM);
      switch (fault) {
        case CROSS_OFFSETS -> controller.report(observation(clock.instant(), 506, 505, HEADROOM));
        case SOURCE_FAILURE -> controller.reportCollectionFailure();
        case STALE -> {
          clock.advance(Duration.ofSeconds(9));
          assertThat(controller.monitor().reasons()).contains("KAFKA_STATUS_STALE")
              .doesNotContain("MATCHING_PARTITION_0_BACKLOG_STALLED");
        }
        case REGRESSED_REPLACEMENT -> controller.report(withOwner(
            observation(clock.instant(), 499, 505, HEADROOM), "replacement-owner"));
        case NOT_READY_REPLACEMENT -> controller.report(
            TradingSystemStatusFixtures.withMatchingState(
                withOwner(next, "replacement-owner"), 0, OperationalComponentState.NOT_READY));
        case FOREIGN_JOURNAL -> {
          final KafkaStatus kafka = next.kafkaStatus();
          controller.report(new TradingSystemObservation(next.riskStatus(), next.matchingFleet(),
              next.criticalConsumers(), new KafkaStatus(
                  kafka.state(),
                  new KafkaStatus.TopicTopology(
                      kafka.topology().commandPartitionCount(),
                      kafka.topology().eventPartitionCount(),
                      "foreign-command",
                      "foreign-event"),
                  false,
                  clock.instant(),
                  "READY")));
        }
        case MISSING_CAPACITY -> controller.report(
            observation(clock.instant(), 501, 505, null));
        case QUARANTINE -> controller.interruptForDurableQuarantine(CriticalConsumer.ACCOUNT);
        case INTEGRITY -> controller.report(
            TradingSystemStatusFixtures.withKafkaEventIdentityConflict(next));
        default -> throw new AssertionError("Unhandled fault: " + fault);
      }
      assertThat(gate.state()).isEqualTo(
          fault == Fault.QUARANTINE || fault == Fault.INTEGRITY || fault == Fault.SOURCE_FAILURE
              ? AdmissionGate.State.MARKET_INTERRUPTED
              : AdmissionGate.State.NEW_ORDERS_PAUSED);
      assertThat(controller.open("operator", "unqualified recovery").accepted()).isFalse();
    }
  }

  @Configuration(proxyBeanMethods = false)
  @EnableConfigurationProperties(GatewayOperationsProperties.class)
  static class OperationPropertiesConfiguration {}

  private ApplicationContextRunner operationsContextRunner(String environment) {
    return new ApplicationContextRunner()
        .withUserConfiguration(GatewayOperationsConfiguration.class,
            OperationPropertiesConfiguration.class)
        .withPropertyValues("simplematch.matching.topology-profile=FIVE_PARTITIONS",
            "simplematch.quickfix-gateway.operations.monitor.enabled=false")
        .withBean(EnvironmentProperties.class, () -> new EnvironmentProperties(environment))
        .withBean(AdmissionGate.class, () -> gate)
        .withBean(DailyFixSessionBoundary.class, () -> mock(DailyFixSessionBoundary.class))
        .withBean(Clock.class, () -> clock)
        .withBean(JdbcTemplate.class, () -> mock(JdbcTemplate.class))
        .withBean(DurableIntentReplayService.class, () -> mock(DurableIntentReplayService.class))
        .withBean(TradingSessionClosePort.class, () -> session -> {});
  }

  private enum CriticalSourceFault {
    CURSOR_REGRESSION, WITNESS_REGRESSION, CROSSED, OLD_PENDING, REPLAY_CHANGED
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

  private enum Fault {
    CROSS_OFFSETS, SOURCE_FAILURE, STALE,
    REGRESSED_REPLACEMENT, NOT_READY_REPLACEMENT, FOREIGN_JOURNAL,
    MISSING_CAPACITY, QUARANTINE, INTEGRITY
  }

  private record OffsetRange(long committed, long end) {}

  private static TradingSystemObservation withConsumerProgress(
      Instant now, CriticalConsumer component, ConsumerPartitionProgress partitionZero) {
    final var source = observation(now, 500, 500, HEADROOM);
    final var consumers = new ArrayList<>(source.criticalConsumers());
    for (int index = 0; index < consumers.size(); index++) {
      final var consumer = consumers.get(index);
      if (consumer.component() == component) {
        final var progress = new ArrayList<>(consumer.partitionProgress());
        progress.set(0, partitionZero);
        consumers.set(index, new CriticalConsumerStatus(component, consumer.state(),
            progress, now, consumer.reason()));
      }
    }
    return new TradingSystemObservation(source.riskStatus(), source.matchingFleet(),
        consumers, source.kafkaStatus());
  }

  private static TradingSystemObservation withOwner(
      TradingSystemObservation source, String owner) {
    final var partitions = new ArrayList<>(source.matchingFleet().partitions());
    final var first = partitions.getFirst();
    partitions.set(0, new MatchingPartitionStatus(
        new MatchingPartitionStatus.OwnerRef(0, owner),
        first.state(),
        first.identity(),
        first.progress(),
        first.observedAt(),
        first.reason()));
    return new TradingSystemObservation(source.riskStatus(),
        new MatchingFleetStatus(partitions, source.matchingFleet().observedAt()),
        source.criticalConsumers(), source.kafkaStatus());
  }

  private static GatewayOperationalController controller(
      AdmissionGate gate, Clock clock) {
    return controller(gate, clock, audit -> {});
  }

  private static GatewayOperationalController controller(
      AdmissionGate gate, Clock clock, OperationAuditStore auditStore) {
    return GatewayOperationalController.local(
        new GatewayAdmissionAutomation(
            gate,
            new OperationalPolicy(
                new OperationalPolicy.AdmissionThresholds(
                    3, Duration.ofSeconds(8), Duration.ofSeconds(30), Duration.ofMinutes(2))),
            session -> {},
            clock),
        new TradingSystemStatusEvaluator(MatchingTopologyProfile.FIVE_PARTITIONS,
            Duration.ofSeconds(8), Duration.ofSeconds(30), Duration.ofMinutes(2)),
        auditStore,
        mock(DurableIntentReplayService.class));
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
    return observation(now, new OffsetRange(committed, end), capacity, now);
  }

  private static TradingSystemObservation observation(
      Instant now, OffsetRange offsets, MatchingNativeCapacity capacity, Instant kafkaStartedAt) {
    final TradingSystemObservation ready = TradingSystemStatusFixtures.readyObservation(now);
    final var partitions = new ArrayList<MatchingPartitionStatus>();
    for (MatchingPartitionStatus partition : ready.matchingFleet().partitions()) {
      final int partitionId = partition.owner().partitionId();
      partitions.add(new MatchingPartitionStatus(
          partition.owner(),
          partition.state(),
          partition.identity(),
          new MatchingPartitionStatus.Progress(
              true,
              partitionId == 0 ? offsets.committed() : 500,
              partitionId == 0 ? offsets.end() : 500,
              Optional.ofNullable(partitionId == 0 ? capacity : HEADROOM)),
          now,
          "READY"));
    }
    final KafkaStatus kafka = ready.kafkaStatus();
    return new TradingSystemObservation(ready.riskStatus(),
        new MatchingFleetStatus(partitions, now), ready.criticalConsumers(), new KafkaStatus(
            kafka.state(),
            new KafkaStatus.TopicTopology(
                kafka.topology().commandPartitionCount(),
                kafka.topology().eventPartitionCount(),
                "AggviRUqSPm6lODoxpVX5g",
                "r1YLL5z2RauNoEe2RI4XnQ"),
            false,
            kafkaStartedAt,
            "READY"));
  }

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
