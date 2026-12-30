package com.simplematch.quickfixgateway.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.SimpleMatchUuids;
import com.simplematch.quickfixgateway.fix.AdmissionGate;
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

class MeteredOperationAuditStoreTest {
  @Test
  void trueOpenPauseReopenSequenceIsDurableBeforeEachTransitionCount() {
    final List<OperationAudit> durable = new ArrayList<>();
    final var registry = new SimpleMeterRegistry();
    final var metered = new MeteredOperationAuditStore(durable::add, registry);
    final OperationAudit open = audit(GatewayOperation.OPEN,
        AdmissionGate.State.OPEN, OperationOutcome.ACCEPTED);
    final OperationAudit pause = pauseAudit();
    final OperationAudit reopen = audit(GatewayOperation.OPEN,
        AdmissionGate.State.OPEN, OperationOutcome.ACCEPTED);
    final OperationAudit redundantOpen = audit(GatewayOperation.OPEN,
        AdmissionGate.State.OPEN, OperationOutcome.ACCEPTED);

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
    final List<OperationAudit> durable = new ArrayList<>();
    final var metered = new MeteredOperationAuditStore(durable::add, registry);
    final List<String> zeroBaseline = registry.scrape().lines()
        .filter(line -> line.startsWith("simplematch_gateway_transitions_total{"))
        .filter(line -> line.contains("from=\"open\""))
        .filter(line -> line.contains("to=\"new_orders_paused\""))
        .toList();
    assertThat(zeroBaseline).hasSize(1);
    assertThat(zeroBaseline.getFirst()).endsWith(" 0.0");
    final var open = audit(GatewayOperation.OPEN,
        AdmissionGate.State.OPEN, OperationOutcome.ACCEPTED);
    final var pause = pauseAudit();
    final var repeatedPause = new OperationAudit(
        UUID.fromString("0198a001-0000-7000-8000-000000000002"),
        pause.command(),
        pause.decision(),
        pause.recordedAt());
    metered.append(open);
    metered.append(pause);
    metered.append(repeatedPause);

    final List<String> matching = registry.scrape().lines()
        .filter(line -> line.startsWith("simplematch_gateway_transitions_total{"))
        .filter(line -> line.contains("from=\"open\""))
        .filter(line -> line.contains("to=\"new_orders_paused\""))
        .toList();
    assertThat(matching).hasSize(1);
    assertThat(matching.getFirst())
        .contains("operation=\"pause_new_orders\"")
        .endsWith(" 1.0");
    assertThat(registry.get("simplematch.gateway.operations")
        .tag("operation", "pause_new_orders")
        .tag("state", "new_orders_paused")
        .tag("outcome", "accepted")
        .functionCounter().count()).isEqualTo(2.0);
    assertThat(registry.scrape()).doesNotContain("MATCHING_PARTITION_0_LAGGING")
        .doesNotContain("0198a001-0000-7000");
    assertThat(durable).containsExactly(open, pause, repeatedPause);
  }

  @Test
  void exporterFailureCannotUndoOrRejectAnAlreadyPersistedAudit() {
    final List<OperationAudit> durable = new ArrayList<>();
    final var unavailable = new SimpleMeterRegistry();
    unavailable.config().meterFilter(new MeterFilter() {
      @Override
      public Meter.Id map(Meter.Id id) {
        throw new IllegalStateException("metrics registration unavailable");
      }
    });
    final OperationAudit audit = pauseAudit();

    new MeteredOperationAuditStore(durable::add, unavailable).append(audit);

    assertThat(durable).containsExactly(audit);
  }

  @Test
  void subsequentRegistryCallbacksCannotBlockDurableAudit() throws Exception {
    final List<OperationAudit> durable = new ArrayList<>();
    final var registry = new SimpleMeterRegistry();
    final var metered = new MeteredOperationAuditStore(durable::add, registry);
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
    final OperationAuditStore unavailable = audit -> {
      throw new IllegalStateException("durable audit unavailable");
    };
    final var registry = new SimpleMeterRegistry();

    assertThatThrownBy(() -> new MeteredOperationAuditStore(unavailable, registry).append(pauseAudit()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("durable audit unavailable");
    assertThat(registry.getMeters()).isNotEmpty().allSatisfy(meter ->
        assertThat(meter.measure()).allSatisfy(value -> assertThat(value.getValue()).isZero()));
  }

  private static OperationAudit pauseAudit() {
    return new OperationAudit(
        UUID.fromString("0198a001-0000-7000-8000-000000000001"),
        new OperationalCommand(
            GatewayOperation.PAUSE_NEW_ORDERS, "system", "MATCHING_PARTITION_0_LAGGING"),
        new OperationAudit.Decision(
            OperationOutcome.ACCEPTED,
            AdmissionGate.State.NEW_ORDERS_PAUSED,
            TradingReadiness.PAUSE_REQUIRED),
        Instant.parse("2026-12-08T00:00:00Z"));
  }

  private static OperationAudit audit(GatewayOperation operation,
      AdmissionGate.State state, OperationOutcome outcome) {
    return new OperationAudit(
        SimpleMatchUuids.uuidV7(),
        new OperationalCommand(operation, "operator", "test"),
        new OperationAudit.Decision(outcome, state, TradingReadiness.OPEN_ELIGIBLE),
        Instant.parse("2026-12-08T00:00:00Z"));
  }
}
