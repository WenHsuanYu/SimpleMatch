package com.simplematch.riskservice.cdc;

import static com.simplematch.config.delivery.DeliveryMetric.CONNECTOR_LAG_EVENTS;
import static com.simplematch.config.delivery.DeliveryMetric.OBSERVATION_UPDATED_AT_UNIX_MS;
import static com.simplematch.config.delivery.DeliveryMetric.OUTBOX_AGE_MILLIS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.delivery.InMemoryDeliveryMetrics;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

class CdcDeliveryMonitorTest {
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-09-02T00:00:05Z"), ZoneOffset.UTC);

  @Test
  @DisplayName("refreshes durable lag and telemetry after the observer group catches up")
  void refreshesDurableLagAndTelemetryAfterTheObserverGroupCatchesUp() {
    final RecordingProgressStore store = new RecordingProgressStore();
    final InMemoryDeliveryMetrics metrics = new InMemoryDeliveryMetrics();
    final CdcDeliveryMonitor monitor =
        new CdcDeliveryMonitor(
            store,
            topic -> true,
            metrics,
            new CdcDeliveryMonitorContext("matching.commands", "matching.commands", CLOCK),
            new TransactionTemplate(new NoOpTransactionManager()));

    monitor.refresh();

    assertThat(store.refreshes)
        .containsExactly("matching.commands|matching.commands|1788307205000");
    assertThat(metrics.observation(CONNECTOR_LAG_EVENTS, "risk-cdc-delivery"))
        .isEqualTo(7L);
    assertThat(metrics.observation(OUTBOX_AGE_MILLIS, "risk-cdc-delivery"))
        .isEqualTo(1_250L);
    assertThat(metrics.observation(OBSERVATION_UPDATED_AT_UNIX_MS, "risk-cdc-delivery"))
        .isEqualTo(1_788_307_205_000L);
  }

  @Test
  @DisplayName("leaves the previous metric to age out while Kafka progress is behind")
  void leavesThePreviousMetricToAgeOutWhileKafkaProgressIsBehind() {
    final RecordingProgressStore store = new RecordingProgressStore();
    final InMemoryDeliveryMetrics metrics = new InMemoryDeliveryMetrics();
    final CdcDeliveryMonitor monitor =
        new CdcDeliveryMonitor(
            store,
            topic -> false,
            metrics,
            new CdcDeliveryMonitorContext("matching.commands", "matching.commands", CLOCK),
            new TransactionTemplate(new NoOpTransactionManager()));

    monitor.refresh();

    assertThat(store.refreshes).isEmpty();
    assertThat(metrics.observation(CONNECTOR_LAG_EVENTS, "risk-cdc-delivery")).isNull();
  }

  @Test
  @DisplayName("superseded durable refresh cannot publish a successful freshness timestamp")
  void supersededRefreshDoesNotPublishFreshTelemetry() {
    final RecordingProgressStore store = new RecordingProgressStore();
    final InMemoryDeliveryMetrics metrics = new InMemoryDeliveryMetrics();
    final TransactionTemplate transactions = new TransactionTemplate(new NoOpTransactionManager());
    final CdcDeliveryMonitor earlier = new CdcDeliveryMonitor(
        store, topic -> true, metrics,
        new CdcDeliveryMonitorContext("matching.commands", "matching.commands", CLOCK),
        transactions);
    earlier.refresh();

    store.rejectRefresh = true;
    final CdcDeliveryMonitor superseded = new CdcDeliveryMonitor(
        store, topic -> true, metrics,
        new CdcDeliveryMonitorContext("matching.commands", "matching.commands",
            Clock.offset(CLOCK, Duration.ofSeconds(1))),
        transactions);

    assertThatThrownBy(superseded::refresh)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("superseded");
    assertThat(metrics.observation(CONNECTOR_LAG_EVENTS, "risk-cdc-delivery")).isEqualTo(7L);
    assertThat(metrics.observation(OUTBOX_AGE_MILLIS, "risk-cdc-delivery"))
        .isEqualTo(1_250L);
    assertThat(metrics.observation(OBSERVATION_UPDATED_AT_UNIX_MS, "risk-cdc-delivery"))
        .isEqualTo(1_788_307_205_000L);
  }

  @Test
  @DisplayName("failed transaction commit leaves telemetry untouched")
  void failedCommitCannotPublishUncommittedRefresh() {
    final RecordingProgressStore store = new RecordingProgressStore();
    final InMemoryDeliveryMetrics metrics = new InMemoryDeliveryMetrics();
    final CdcDeliveryMonitor monitor = new CdcDeliveryMonitor(
        store, topic -> true, metrics,
        new CdcDeliveryMonitorContext("matching.commands", "matching.commands", CLOCK),
        new TransactionTemplate(new NoOpTransactionManager(true)));

    assertThatThrownBy(monitor::refresh)
        .isInstanceOf(TransactionSystemException.class)
        .hasMessageContaining("commit failed");
    assertThat(store.refreshes).hasSize(1);
    assertThat(metrics.observation(CONNECTOR_LAG_EVENTS, "risk-cdc-delivery")).isNull();
    assertThat(metrics.observation(OUTBOX_AGE_MILLIS, "risk-cdc-delivery")).isNull();
    assertThat(metrics.observation(OBSERVATION_UPDATED_AT_UNIX_MS, "risk-cdc-delivery"))
        .isNull();
  }

  private static final class RecordingProgressStore implements CdcDeliveryProgressStore {
    private final List<String> refreshes = new ArrayList<>();
    private boolean rejectRefresh;

    @Override
    public CdcDeliveryObservationResult observe(CdcDeliveryObservation observation) {
      throw new UnsupportedOperationException("not used by this test");
    }

    @Override
    public CdcDeliverySnapshot refresh(String metricName, String topic, long measuredAtUnixMs) {
      if (rejectRefresh) {
        throw new IllegalStateException("CDC delivery refresh was superseded");
      }
      refreshes.add(metricName + "|" + topic + "|" + measuredAtUnixMs);
      return new CdcDeliverySnapshot(7, 1_250);
    }
  }

  private static final class NoOpTransactionManager implements PlatformTransactionManager {
    private final boolean failCommit;

    private NoOpTransactionManager() {
      this(false);
    }

    private NoOpTransactionManager(boolean failCommit) {
      this.failCommit = failCommit;
    }

    @Override
    public TransactionStatus getTransaction(TransactionDefinition definition)
        throws TransactionException {
      return new SimpleTransactionStatus();
    }

    @Override
    public void commit(TransactionStatus status) throws TransactionException {
      if (failCommit) {
        throw new TransactionSystemException("CDC transaction commit failed");
      }
    }

    @Override
    public void rollback(TransactionStatus status) throws TransactionException {}
  }
}
