package com.simplematch.riskservice.store;

import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.riskservice.cdc.CdcDeliveryObservation;
import com.simplematch.riskservice.cdc.CdcDeliveryObservationResult;
import com.simplematch.riskservice.cdc.CdcDeliveryProgressStore;
import com.simplematch.riskservice.cdc.CdcDeliverySnapshot;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** JDBC persistence adapter for Risk-owned CDC delivery evidence. */
public final class JdbcCdcDeliveryProgressStore implements CdcDeliveryProgressStore {
  private final JdbcTemplate jdbc;

  /**
   * Creates the thin adapter over the Risk datasource.
   *
   * @param jdbc Risk-owned JDBC template
   * @throws NullPointerException if {@code jdbc} is {@code null}
   */
  public JdbcCdcDeliveryProgressStore(JdbcTemplate jdbc) {
    this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
  }

  @Override
  public CdcDeliveryObservationResult observe(CdcDeliveryObservation observation) {
    Objects.requireNonNull(observation, "observation");
    final DeliveryPosition position = observation.position();
    final int insertedRows =
        jdbc.update(
            """
            INSERT INTO risk_service.cdc_delivery_observation
              (event_id, topic, partition_id, kafka_offset, observed_at_unix_ms, envelope_sha256)
            SELECT event_id, ?, ?, ?, ?, risk_service.cdc_outbox_envelope_sha256(o)
            FROM risk_service.outbox o
            WHERE event_id = ? AND topic = ?
              AND message_key = ?
              AND payload = ?
              AND payload_type = ?
              AND headers_json = ?
              AND (kafka_partition_id IS NULL OR kafka_partition_id = ?)
              AND created_at_unix_ms = ?
              AND NOT EXISTS (
                SELECT 1 FROM risk_service.cdc_delivery_observation WHERE event_id = ?)
            ON CONFLICT (event_id) DO NOTHING
            """,
            position.topic(),
            position.partition(),
            position.offset(),
            observation.observedAtUnixMs(),
            observation.eventId(),
            position.topic(),
            observation.messageKey(),
            observation.payload(),
            observation.payloadType(),
            observation.headersJson(),
            position.partition(),
            observation.publishedAtUnixMs(),
            observation.eventId());
    if (insertedRows > 0) {
      return CdcDeliveryObservationResult.RECORDED;
    }
    if (!observationExists(observation.eventId())) {
      return CdcDeliveryObservationResult.NOT_CORRELATED;
    }
    return matchesRecordedEventAndOutbox(observation)
        ? CdcDeliveryObservationResult.ALREADY_RECORDED
        : CdcDeliveryObservationResult.CONFLICT;
  }

  private boolean observationExists(UUID eventId) {
    return Boolean.TRUE.equals(
        jdbc.query(
            "SELECT 1 FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            (ResultSetExtractor<Boolean>) resultSet -> resultSet.next(),
            eventId));
  }

  /** Matches event content and topic/partition; a retry may have a different Kafka offset. */
  private boolean matchesRecordedEventAndOutbox(CdcDeliveryObservation observation) {
    final DeliveryPosition position = observation.position();
    return Boolean.TRUE.equals(
        jdbc.query(
            """
            SELECT 1
            FROM risk_service.cdc_delivery_observation d
            JOIN risk_service.outbox o ON o.event_id = d.event_id
            WHERE d.event_id = ?
              AND d.topic = ?
              AND d.partition_id = ?
              AND d.envelope_sha256 = risk_service.cdc_outbox_envelope_sha256(o)
              AND o.topic = ?
              AND o.message_key = ?
              AND o.payload = ?
              AND o.payload_type = ?
              AND o.headers_json = ?
              AND (o.kafka_partition_id IS NULL OR o.kafka_partition_id = ?)
              AND o.created_at_unix_ms = ?
            """,
            (ResultSetExtractor<Boolean>) resultSet -> resultSet.next(),
            observation.eventId(),
            position.topic(),
            position.partition(),
            position.topic(),
            observation.messageKey(),
            observation.payload(),
            observation.payloadType(),
            observation.headersJson(),
            position.partition(),
            observation.publishedAtUnixMs()));
  }

  @Override
  public CdcDeliverySnapshot refresh(String metricName, String topic, long measuredAtUnixMs) {
    requireText(metricName, "metricName");
    requireText(topic, "topic");
    if (measuredAtUnixMs < 0) {
      throw new IllegalArgumentException("measuredAtUnixMs must not be negative");
    }
    requireRefreshTransaction(metricName);
    final long previouslyMeasuredAt = lockPriorMeasurement(metricName);
    if (measuredAtUnixMs <= previouslyMeasuredAt) {
      throw new IllegalStateException("CDC delivery refresh timestamp is equal to or older "
          + "than stored: " + metricName);
    }
    final CdcDeliverySnapshot measured = measureBacklog(topic, measuredAtUnixMs);
    final int updatedRows =
        jdbc.update(
            """
            UPDATE risk_service.cdc_delivery_lag
            SET lag_events = ?, updated_at_unix_ms = ?
            WHERE metric_name = ?
            """,
            measured.lagEvents(),
            measuredAtUnixMs,
            metricName);
    if (updatedRows != 1) {
      throw new IllegalStateException("CDC delivery metric row is missing: " + metricName);
    }
    return measured;
  }

  private void requireRefreshTransaction(String metricName) {
    if (!TransactionSynchronizationManager.isActualTransactionActive()
        || !TransactionSynchronizationManager.hasResource(jdbc.getDataSource())) {
      throw new IllegalStateException(
          "CDC delivery refresh requires a datasource-bound transaction: " + metricName);
    }
    // PostgreSQL READ COMMITTED takes a new snapshot after the row lock is granted.
    // REPEATABLE READ and SERIALIZABLE may retain a snapshot from before the wait.
    if (!"read committed".equals(jdbc.queryForObject(
        "SELECT current_setting('transaction_isolation')", String.class))) {
      throw new IllegalStateException("CDC delivery refresh requires READ COMMITTED: "
          + metricName);
    }
  }

  private long lockPriorMeasurement(String metricName) {
    // Lock the durable row before measuring, so concurrent replicas cannot commit stale snapshots.
    final Long previouslyMeasuredAt = jdbc.query(
        "SELECT updated_at_unix_ms FROM risk_service.cdc_delivery_lag "
            + "WHERE metric_name = ? FOR UPDATE",
        (ResultSetExtractor<Long>) resultSet -> {
          if (!resultSet.next()) {
            return null;
          }
          return resultSet.getLong("updated_at_unix_ms");
        },
        metricName);
    if (previouslyMeasuredAt == null) {
      throw new IllegalStateException("CDC delivery metric row is missing: " + metricName);
    }
    return previouslyMeasuredAt;
  }

  private CdcDeliverySnapshot measureBacklog(String topic, long measuredAtUnixMs) {
    return jdbc.queryForObject(
        """
        SELECT COUNT(*) AS lag_events, MIN(o.created_at_unix_ms) AS oldest_created_at
        FROM risk_service.outbox o
        LEFT JOIN risk_service.cdc_delivery_observation d ON d.event_id = o.event_id
        WHERE COALESCE(d.topic, o.topic) = ?
          AND (d.event_id IS NULL
            OR d.envelope_sha256 IS DISTINCT FROM risk_service.cdc_outbox_envelope_sha256(o))
        """,
        (resultSet, rowNumber) -> {
          final long lagEvents = resultSet.getLong("lag_events");
          final Long oldestCreatedAt = resultSet.getObject("oldest_created_at", Long.class);
          final long oldestAge =
              oldestCreatedAt == null ? 0 : Math.max(0, measuredAtUnixMs - oldestCreatedAt);
          return new CdcDeliverySnapshot(lagEvents, oldestAge);
        },
        topic);
  }

  private static void requireText(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
  }
}
