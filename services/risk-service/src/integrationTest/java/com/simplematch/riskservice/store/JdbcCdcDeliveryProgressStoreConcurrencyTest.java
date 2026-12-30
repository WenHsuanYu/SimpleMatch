package com.simplematch.riskservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.riskservice.cdc.CdcDeliveryEnvelope;
import com.simplematch.riskservice.cdc.CdcDeliveryObservation;
import com.simplematch.riskservice.cdc.CdcDeliveryObservationResult;
import com.simplematch.riskservice.cdc.CdcDeliveryProgressStore;
import com.simplematch.riskservice.cdc.CdcDeliverySnapshot;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementCreator;
import org.springframework.jdbc.core.SqlProvider;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** Real PostgreSQL interleavings at the Risk CDC observation and lag persistence seams. */
class JdbcCdcDeliveryProgressStoreConcurrencyTest {
  private static final UUID EVENT_ID =
      UUID.fromString("01990f4a-ff80-7c2c-b71c-33caa9b271d2");
  private static final byte[] PAYLOAD = {1, 2, 3};
  private static final String TYPE = "simplematch.matching.runtime.v1.MatchingCommand";
  private static final String HEADERS = "{\"trace-id\":\"cdc-test\"}";
  private DataSource source;
  private JdbcTemplate jdbc;
  private CdcDeliveryProgressStore store;

  @BeforeEach
  void prepare() {
    source = PostgresTestDatabase.create("risk-service");
    Flyway.configure().dataSource(source).schemas("risk_service")
        .defaultSchema("risk_service").locations("classpath:db/migration/risk-service")
        .load().migrate();
    jdbc = new JdbcTemplate(source);
    store = new JdbcCdcDeliveryProgressStore(jdbc);
    jdbc.update(
        "INSERT INTO risk_service.outbox ("
            + "command_id, topic, message_key, kafka_partition_id, payload, payload_type, "
            + "headers_json, created_at_unix_ms, aggregate_type, aggregate_id, created_at) "
            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        EVENT_ID, "matching.commands", EVENT_ID.toString(), 2, PAYLOAD,
        TYPE, HEADERS, 100L, "risk_submission", EVENT_ID.toString(),
        Timestamp.from(Instant.ofEpochMilli(100L)));
  }

  @Test
  @DisplayName("two simultaneous deliveries retain one first observation and two safe outcomes")
  void concurrentObservationsRetainOneFirstWriter() throws Exception {
    final CyclicBarrier ready = new CyclicBarrier(3);
    try (var executor = Executors.newFixedThreadPool(2)) {
      final var first = executor.submit(() -> {
        ready.await(10, TimeUnit.SECONDS);
        return store.recordObservation(observation(14L));
      });
      final var second = executor.submit(() -> {
        ready.await(10, TimeUnit.SECONDS);
        return store.recordObservation(observation(19L));
      });
      ready.await(10, TimeUnit.SECONDS);

      assertThat(List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
          .containsExactlyInAnyOrder(
              CdcDeliveryObservationResult.RECORDED,
              CdcDeliveryObservationResult.ALREADY_RECORDED);
    }
    assertThat(jdbc.queryForObject(
            "SELECT COUNT(*) FROM risk_service.cdc_delivery_observation", Long.class))
        .isEqualTo(1L);
    assertThat(jdbc.queryForObject(
            "SELECT kafka_offset FROM risk_service.cdc_delivery_observation WHERE command_id = ?",
            Long.class, EVENT_ID))
        .isIn(14L, 19L);
    assertThat(jdbc.queryForObject(
            "SELECT octet_length(envelope_sha256) "
                + "FROM risk_service.cdc_delivery_observation WHERE command_id = ?",
            Integer.class, EVENT_ID))
        .isEqualTo(32);
  }

  @Test
  @DisplayName("an earlier lag measurement cannot overwrite a newer committed measurement")
  void earlierMeasurementCannotOverwriteNewerCommittedRefresh() throws Exception {
    final CountDownLatch earlierMeasured = new CountDownLatch(1);
    final CountDownLatch releaseEarlier = new CountDownLatch(1);
    final CountDownLatch newerRequested = new CountDownLatch(1);
    final AtomicInteger newerBackendPid = new AtomicInteger();
    final JdbcTemplate blocked =
        new JdbcTemplate(source) {
          @Override
          public int update(PreparedStatementCreator psc) {
            if (psc instanceof SqlProvider provider
                && provider.getSql() != null
                && provider.getSql().contains("UPDATE risk_service.cdc_delivery_lag")) {
              earlierMeasured.countDown();
              try {
                if (!releaseEarlier.await(15, TimeUnit.SECONDS)) {
                  throw new IllegalStateException("earlier refresh was never released");
                }
              } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                    "interrupted while holding earlier CDC snapshot", interrupted);
              }
            }
            return super.update(psc);
          }
        };
    final CdcDeliveryProgressStore earlier = new JdbcCdcDeliveryProgressStore(blocked);
    final TransactionTemplate transactions =
        new TransactionTemplate(new DataSourceTransactionManager(source));
    try (var executor = Executors.newFixedThreadPool(2)) {
      final var prior = executor.submit(() -> transactions.execute(
          status -> earlier.refreshLag("matching.commands", "matching.commands", 1_000L)));
      Future<CdcDeliverySnapshot> newer;
      try {
        assertThat(earlierMeasured.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(store.recordObservation(observation(14L)))
            .isEqualTo(CdcDeliveryObservationResult.RECORDED);
        newer = executor.submit(() -> {
          return transactions.execute(status -> {
            newerBackendPid.set(jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class));
            newerRequested.countDown();
            return store.refreshLag("matching.commands", "matching.commands", 2_000L);
          });
        });
        assertThat(newerRequested.await(10, TimeUnit.SECONDS)).isTrue();
        awaitPostgresLockWait(newerBackendPid.get());
      } finally {
        releaseEarlier.countDown();
      }
      assertThat(prior.get(10, TimeUnit.SECONDS).lagEvents()).isEqualTo(1);
      assertThat(newer.get(10, TimeUnit.SECONDS).lagEvents()).isZero();
    }
    assertThat(jdbc.queryForObject(
            "SELECT lag_events FROM risk_service.cdc_delivery_lag "
                + "WHERE metric_name = 'matching.commands'", Long.class))
        .isZero();
    assertThat(jdbc.queryForObject(
            "SELECT updated_at_unix_ms FROM risk_service.cdc_delivery_lag "
                + "WHERE metric_name = 'matching.commands'", Long.class))
        .isEqualTo(2_000L);
  }

  @Test
  @DisplayName("an older measuring clock cannot regress a newer durable refresh timestamp")
  void olderClockCannotRegressTheCommittedRefreshTimestamp() {
    final TransactionTemplate transactions =
        new TransactionTemplate(new DataSourceTransactionManager(source));
    assertThat(transactions.execute(status ->
        store.refreshLag("matching.commands", "matching.commands", 2_000L)).lagEvents())
        .isEqualTo(1);

    assertThatThrownBy(() -> transactions.execute(status ->
            store.refreshLag("matching.commands", "matching.commands", 1_000L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("older");
    assertThat(jdbc.queryForObject(
            "SELECT updated_at_unix_ms FROM risk_service.cdc_delivery_lag "
                + "WHERE metric_name = 'matching.commands'", Long.class))
        .isEqualTo(2_000L);
  }

  @Test
  @DisplayName("equal refresh timestamps do not replace committed evidence or extend freshness")
  void equalTimestampCannotReplaceCommittedRefresh() {
    final TransactionTemplate transactions =
        new TransactionTemplate(new DataSourceTransactionManager(source));
    assertThat(transactions.execute(status ->
        store.refreshLag("matching.commands", "matching.commands", 2_000L)).lagEvents())
        .isEqualTo(1);
    assertThat(store.recordObservation(observation(14L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    assertThatThrownBy(() -> transactions.execute(status ->
        store.refreshLag("matching.commands", "matching.commands", 2_000L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("timestamp");
    assertThat(jdbc.queryForObject(
            "SELECT lag_events FROM risk_service.cdc_delivery_lag "
                + "WHERE metric_name = 'matching.commands'", Long.class))
        .isEqualTo(1L);
    assertThat(jdbc.queryForObject(
            "SELECT updated_at_unix_ms FROM risk_service.cdc_delivery_lag "
                + "WHERE metric_name = 'matching.commands'", Long.class))
        .isEqualTo(2_000L);
  }

  @Test
  @DisplayName("refresh requires an actual transaction bound to its datasource")
  void refreshRequiresDatasourceTransaction() {
    assertThatThrownBy(() -> store.refreshLag("matching.commands", "matching.commands", 2_000L))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("transaction");
    assertThat(jdbc.queryForObject(
            "SELECT updated_at_unix_ms FROM risk_service.cdc_delivery_lag "
                + "WHERE metric_name = 'matching.commands'", Long.class))
        .isZero();
  }

  @Test
  @DisplayName("a transaction bound to a different datasource cannot protect the metric row")
  void refreshRejectsTransactionBoundToDifferentDatasource() {
    final TransactionTemplate unrelatedTransactions = new TransactionTemplate(
        new DataSourceTransactionManager(new DelegatingDataSource(source)));

    assertThatThrownBy(() -> unrelatedTransactions.execute(status ->
        store.refreshLag("matching.commands", "matching.commands", 2_000L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("datasource-bound transaction");
    assertThat(jdbc.queryForObject(
            "SELECT updated_at_unix_ms FROM risk_service.cdc_delivery_lag "
                + "WHERE metric_name = 'matching.commands'", Long.class))
        .isZero();
  }

  @Test
  @DisplayName("refresh rejects repeatable-read snapshots that predate row-lock acquisition")
  void refreshRequiresReadCommittedIsolation() {
    final TransactionTemplate transactions =
        new TransactionTemplate(new DataSourceTransactionManager(source));
    transactions.setIsolationLevel(TransactionTemplate.ISOLATION_REPEATABLE_READ);

    assertThatThrownBy(() -> transactions.execute(status ->
        store.refreshLag("matching.commands", "matching.commands", 2_000L)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("READ COMMITTED");
    assertThat(jdbc.queryForObject(
            "SELECT updated_at_unix_ms FROM risk_service.cdc_delivery_lag "
                + "WHERE metric_name = 'matching.commands'", Long.class))
        .isZero();
  }

  @Test
  @DisplayName("rolled back refresh cannot advance durable CDC evidence")
  void rolledBackRefreshDoesNotAdvanceEvidence() {
    final TransactionTemplate transactions =
        new TransactionTemplate(new DataSourceTransactionManager(source));
    transactions.execute(status -> {
      assertThat(store.refreshLag("matching.commands", "matching.commands", 2_000L).lagEvents())
          .isEqualTo(1);
      status.setRollbackOnly();
      return null;
    });

    assertThat(jdbc.queryForObject(
            "SELECT updated_at_unix_ms FROM risk_service.cdc_delivery_lag "
                + "WHERE metric_name = 'matching.commands'", Long.class))
        .isZero();
    assertThat(transactions.execute(status ->
        store.refreshLag("matching.commands", "matching.commands", 1_000L)).lagEvents())
        .isEqualTo(1);
  }

  private void awaitPostgresLockWait(int backendPid) {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (System.nanoTime() < deadline) {
      final String waitType = jdbc.queryForObject(
          "SELECT wait_event_type FROM pg_stat_activity WHERE pid = ?", String.class,
          backendPid);
      if ("Lock".equals(waitType)) {
        return;
      }
      // Poll actual PostgreSQL lock state; wall-clock delay never serves as proof of blocking.
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
    }
    throw new AssertionError("Concurrent refresh did not wait on a PostgreSQL row lock");
  }

  private static CdcDeliveryObservation observation(long offset) {
    return new CdcDeliveryObservation(
        new CdcDeliveryEnvelope(
            EVENT_ID,
            EVENT_ID.toString(),
            new CdcDeliveryEnvelope.Payload(PAYLOAD, TYPE, HEADERS),
            100L),
        new DeliveryPosition("matching.commands", 2, offset), 1_000L);
  }
}
