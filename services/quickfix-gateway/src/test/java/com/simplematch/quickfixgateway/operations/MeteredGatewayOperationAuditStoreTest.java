package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.quickfixgateway.fix.GatewayAdmissionGate;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class MeteredGatewayOperationAuditStoreTest {
  @Test
  void durablePauseHasStableMonotonicCounterIndependentOfScrapeTiming() {
    final List<GatewayOperationAudit> durable = new ArrayList<>();
    final var registry = new SimpleMeterRegistry();
    final var metered = new MeteredGatewayOperationAuditStore(durable::add, registry);
    final GatewayOperationAudit open = audit(GatewayOperation.OPEN,
        GatewayAdmissionGate.State.OPEN, GatewayOperationOutcome.ACCEPTED);
    final GatewayOperationAudit pause = pauseAudit();
    final GatewayOperationAudit nextPause = new GatewayOperationAudit(
        UUID.fromString("00000000-0000-0000-0000-000000000002"),
        pause.operation(), pause.actor(), pause.reason(), pause.outcome(),
        pause.gateState(), pause.readiness(), pause.recordedAt());

    metered.append(open);
    metered.append(pause);
    metered.append(nextPause);

    assertThat(durable).containsExactly(open, pause, nextPause);
    assertThat(registry.get("simplematch.gateway.operations")
        .tag("operation", "pause_new_orders")
        .tag("state", "new_orders_paused")
        .tag("outcome", "accepted")
        .functionCounter().count()).isEqualTo(2.0);
    assertThat(registry.get("simplematch.gateway.transitions")
        .tag("from", "open")
        .tag("to", "new_orders_paused")
        .tag("operation", "pause_new_orders")
        .functionCounter().count()).isEqualTo(1.0);
  }

  @Test
  void trueOpenPauseReopenSequenceIsDurableBeforeEachTransitionCount() {
    final List<GatewayOperationAudit> durable = new ArrayList<>();
    final var registry = new SimpleMeterRegistry();
    final var metered = new MeteredGatewayOperationAuditStore(durable::add, registry);
    final GatewayOperationAudit open = audit(GatewayOperation.OPEN,
        GatewayAdmissionGate.State.OPEN, GatewayOperationOutcome.ACCEPTED);
    final GatewayOperationAudit pause = pauseAudit();
    final GatewayOperationAudit reopen = audit(GatewayOperation.OPEN,
        GatewayAdmissionGate.State.OPEN, GatewayOperationOutcome.ACCEPTED);
    final GatewayOperationAudit redundantOpen = audit(GatewayOperation.OPEN,
        GatewayAdmissionGate.State.OPEN, GatewayOperationOutcome.ACCEPTED);

    metered.append(open);
    metered.append(pause);
    metered.append(reopen);
    metered.append(redundantOpen);

    assertThat(durable).containsExactly(open, pause, reopen, redundantOpen);
    assertThat(registry.get("simplematch.gateway.transitions")
        .tag("from", "pre_open").tag("to", "open")
        .tag("operation", "open").functionCounter().count()).isEqualTo(1.0);
    assertThat(registry.get("simplematch.gateway.transitions")
        .tag("from", "open").tag("to", "new_orders_paused")
        .tag("operation", "pause_new_orders").functionCounter().count()).isEqualTo(1.0);
    assertThat(registry.get("simplematch.gateway.transitions")
        .tag("from", "new_orders_paused").tag("to", "open")
        .tag("operation", "open").functionCounter().count()).isEqualTo(1.0);
  }

  @Test
  void prometheusExpositionUsesDashboardTransitionCounterWithOnlyEnumLabels() {
    final var registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    final List<GatewayOperationAudit> durable = new ArrayList<>();
    final var metered = new MeteredGatewayOperationAuditStore(durable::add, registry);
    final List<String> zeroBaseline = registry.scrape().lines()
        .filter(line -> line.startsWith("simplematch_gateway_transitions_total{"))
        .filter(line -> line.contains("from=\"open\""))
        .filter(line -> line.contains("to=\"new_orders_paused\""))
        .toList();
    assertThat(zeroBaseline).hasSize(1);
    assertThat(zeroBaseline.getFirst()).endsWith(" 0.0");
    metered.append(audit(GatewayOperation.OPEN,
        GatewayAdmissionGate.State.OPEN, GatewayOperationOutcome.ACCEPTED));
    metered.append(pauseAudit());
    metered.append(pauseAudit());

    final List<String> matching = registry.scrape().lines()
        .filter(line -> line.startsWith("simplematch_gateway_transitions_total{"))
        .filter(line -> line.contains("from=\"open\""))
        .filter(line -> line.contains("to=\"new_orders_paused\""))
        .toList();
    assertThat(matching).hasSize(1);
    assertThat(matching.getFirst())
        .contains("operation=\"pause_new_orders\"")
        .endsWith(" 1.0");
    assertThat(registry.scrape()).doesNotContain("MATCHING_PARTITION_0_LAGGING")
        .doesNotContain("00000000-0000-0000");
    assertThat(durable).hasSize(3);
  }

  @Test
  void exporterFailureCannotUndoOrRejectAnAlreadyPersistedAudit() {
    final List<GatewayOperationAudit> durable = new ArrayList<>();
    final var unavailable = new SimpleMeterRegistry();
    unavailable.config().meterFilter(new MeterFilter() {
      @Override
      public Meter.Id map(Meter.Id id) {
        throw new IllegalStateException("metrics registration unavailable");
      }
    });
    final GatewayOperationAudit audit = pauseAudit();

    new MeteredGatewayOperationAuditStore(durable::add, unavailable).append(audit);

    assertThat(durable).containsExactly(audit);
  }

  @Test
  void subsequentRegistryCallbacksCannotBlockDurableAudit() throws Exception {
    final List<GatewayOperationAudit> durable = new ArrayList<>();
    final var registry = new SimpleMeterRegistry();
    final var metered = new MeteredGatewayOperationAuditStore(durable::add, registry);
    final var release = new CountDownLatch(1);
    registry.config().onMeterAdded(meter -> {
      try {
        release.await();
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
    });
    try (var executor = Executors.newSingleThreadExecutor()) {
      try {
        executor.submit(() -> metered.append(pauseAudit())).get(2, TimeUnit.SECONDS);
        assertThat(durable).containsExactly(pauseAudit());
      } finally {
        release.countDown();
      }
    }
  }

  @Test
  void durableAuditFailuresRemainFailuresDespiteTelemetry() {
    final GatewayOperationAuditStore unavailable = audit -> {
      throw new IllegalStateException("durable audit unavailable");
    };
    final var registry = new SimpleMeterRegistry();

    assertThatThrownBy(() -> new MeteredGatewayOperationAuditStore(unavailable, registry)
        .append(pauseAudit()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("durable audit unavailable");
    assertThat(registry.getMeters()).isNotEmpty().allSatisfy(meter ->
        assertThat(meter.measure()).allSatisfy(value -> assertThat(value.getValue()).isZero()));
  }

  private static GatewayOperationAudit pauseAudit() {
    return new GatewayOperationAudit(
        UUID.fromString("00000000-0000-0000-0000-000000000001"),
        GatewayOperation.PAUSE_NEW_ORDERS, "system", "MATCHING_PARTITION_0_LAGGING",
        GatewayOperationOutcome.ACCEPTED,
        GatewayAdmissionGate.State.NEW_ORDERS_PAUSED,
        TradingReadiness.PAUSE_REQUIRED,
        Instant.parse("2026-12-08T00:00:00Z"));
  }

  private static GatewayOperationAudit audit(GatewayOperation operation,
      GatewayAdmissionGate.State state, GatewayOperationOutcome outcome) {
    return new GatewayOperationAudit(UUID.randomUUID(), operation, "operator", "test",
        outcome, state, TradingReadiness.OPEN_ELIGIBLE,
        Instant.parse("2026-12-08T00:00:00Z"));
  }
}
