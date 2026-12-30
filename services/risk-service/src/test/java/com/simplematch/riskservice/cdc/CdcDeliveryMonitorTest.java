package com.simplematch.riskservice.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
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
  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

  @AfterEach
  void closeRegistry() {
    registry.close();
  }

  @Test
  @DisplayName("refreshes durable lag and telemetry after the observer group catches up")
  void refreshesDurableLagAndTelemetryAfterTheObserverGroupCatchesUp() {
    final RecordingProgressStore store = new RecordingProgressStore();
    final CdcDeliveryMonitor monitor =
        CdcDeliveryMonitor.builder(
                store,
                topic -> true,
                new CdcDeliveryMonitorContext("matching.commands", "matching.commands", CLOCK),
                new TransactionTemplate(new NoOpTransactionManager()))
            .meterRegistry(registry)
            .build();

    monitor.refresh();

    assertThat(store.refreshes)
        .containsExactly("matching.commands|matching.commands|1788307205000");
    assertThat(observation("connector_lag_events")).extracting(Gauge::value).isEqualTo(7.0);
    assertThat(observation("outbox_age_millis")).extracting(Gauge::value).isEqualTo(1_250.0);
    assertThat(observation("observation_updated_at_unix_ms")).extracting(Gauge::value)
        .isEqualTo(1_788_307_205_000.0);
  }

  @Test
  @DisplayName("leaves the previous metric to age out while Kafka progress is behind")
  void leavesThePreviousMetricToAgeOutWhileKafkaProgressIsBehind() {
    final RecordingProgressStore store = new RecordingProgressStore();
    final CdcDeliveryMonitor monitor =
        CdcDeliveryMonitor.builder(
                store,
                topic -> false,
                new CdcDeliveryMonitorContext("matching.commands", "matching.commands", CLOCK),
                new TransactionTemplate(new NoOpTransactionManager()))
            .meterRegistry(registry)
            .build();

    monitor.refresh();

    assertThat(store.refreshes).isEmpty();
    assertThat(observation("connector_lag_events")).isNull();
  }

  @Test
  @DisplayName("superseded durable refresh cannot publish a successful freshness timestamp")
  void supersededRefreshDoesNotPublishFreshTelemetry() {
    final RecordingProgressStore store = new RecordingProgressStore();
    final TransactionTemplate transactions = new TransactionTemplate(new NoOpTransactionManager());
    final CdcDeliveryMonitor earlier =
        CdcDeliveryMonitor.builder(
                store,
                topic -> true,
                new CdcDeliveryMonitorContext("matching.commands", "matching.commands", CLOCK),
                transactions)
            .meterRegistry(registry)
            .build();
    earlier.refresh();

    store.rejectRefresh = true;
    final CdcDeliveryMonitor superseded =
        CdcDeliveryMonitor.builder(
                store,
                topic -> true,
                new CdcDeliveryMonitorContext(
                    "matching.commands",
                    "matching.commands",
                    Clock.offset(CLOCK, Duration.ofSeconds(1))),
                transactions)
            .meterRegistry(registry)
            .build();

    assertThatThrownBy(superseded::refresh)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("superseded");
    assertThat(observation("connector_lag_events")).extracting(Gauge::value).isEqualTo(7.0);
    assertThat(observation("outbox_age_millis")).extracting(Gauge::value).isEqualTo(1_250.0);
    assertThat(observation("observation_updated_at_unix_ms")).extracting(Gauge::value)
        .isEqualTo(1_788_307_205_000.0);
  }

  @Test
  @DisplayName("failed transaction commit leaves telemetry untouched")
  void failedCommitCannotPublishUncommittedRefresh() {
    final RecordingProgressStore store = new RecordingProgressStore();
    final CdcDeliveryMonitor monitor =
        CdcDeliveryMonitor.builder(
                store,
                topic -> true,
                new CdcDeliveryMonitorContext("matching.commands", "matching.commands", CLOCK),
                new TransactionTemplate(new NoOpTransactionManager(true)))
            .meterRegistry(registry)
            .build();

    assertThatThrownBy(monitor::refresh)
        .isInstanceOf(TransactionSystemException.class)
        .hasMessageContaining("commit failed");
    assertThat(store.refreshes).hasSize(1);
    assertThat(observation("connector_lag_events")).isNull();
    assertThat(observation("outbox_age_millis")).isNull();
    assertThat(observation("observation_updated_at_unix_ms")).isNull();
  }

  private Gauge observation(String metric) {
    return registry.find("simplematch.delivery.observations")
        .tags("metric", metric, "component", "risk-cdc-delivery").gauge();
  }

  private static final class RecordingProgressStore implements CdcDeliveryProgressStore {
    private final List<String> refreshes = new ArrayList<>();
    private boolean rejectRefresh;

    @Override
    public CdcDeliveryObservationResult recordObservation(CdcDeliveryObservation observation) {
      throw new UnsupportedOperationException("not used by this test");
    }

    @Override
    public CdcDeliverySnapshot refreshLag(String metricName, String topic, long measuredAtUnixMs) {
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
