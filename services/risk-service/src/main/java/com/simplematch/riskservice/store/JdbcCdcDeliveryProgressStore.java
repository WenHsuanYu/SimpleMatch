package com.simplematch.riskservice.store;

import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.riskservice.cdc.CdcDeliveryObservation;
import com.simplematch.riskservice.cdc.CdcDeliveryObservationResult;
import com.simplematch.riskservice.cdc.CdcDeliveryProgressStore;
import com.simplematch.riskservice.cdc.CdcDeliverySnapshot;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** JDBC persistence adapter for Risk-owned CDC delivery evidence. */
public final class JdbcCdcDeliveryProgressStore implements CdcDeliveryProgressStore {
  private final JdbcClient jdbcClient;
  private final DataSource dataSource;

  /**
   * Creates the thin adapter over Spring Boot's auto-configured JdbcClient and DataSource.
   *
   * @param jdbcClient Risk-owned fluent JDBC client
   * @param dataSource Risk-owned DataSource used to verify active transaction binding
   */
  public JdbcCdcDeliveryProgressStore(JdbcClient jdbcClient, DataSource dataSource) {
    this.jdbcClient = Objects.requireNonNull(jdbcClient, "jdbcClient");
    this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
  }

  /**
   * Convenience constructor wrapping a caller-supplied JdbcTemplate.
   *
   * @param jdbc Risk-owned JDBC template
   */
  public JdbcCdcDeliveryProgressStore(JdbcTemplate jdbc) {
    this(
        JdbcClient.create(Objects.requireNonNull(jdbc, "jdbc")),
        Objects.requireNonNull(jdbc.getDataSource(), "dataSource"));
  }

  @Override
  public CdcDeliveryObservationResult recordObservation(CdcDeliveryObservation observation) {
    Objects.requireNonNull(observation, "observation");
    final DeliveryPosition position = observation.position();
    final int insertedRows =
        jdbcClient
            .sql(
                """
                INSERT INTO risk_service.cdc_delivery_observation
                  (command_id, topic, partition_id, kafka_offset, observed_at_unix_ms, envelope_sha256)
                SELECT command_id, :topic, :partitionId, :kafkaOffset, :observedAtUnixMs,
                       risk_service.cdc_outbox_envelope_sha256(o)
                FROM risk_service.outbox o
                WHERE command_id = :commandId AND topic = :topic
                  AND message_key = :messageKey
                  AND payload = :payload
                  AND payload_type = :payloadType
                  AND headers_json = :headersJson
                  AND (kafka_partition_id IS NULL OR kafka_partition_id = :partitionId)
                  AND created_at_unix_ms = :publishedAtUnixMs
                  AND NOT EXISTS (
                    SELECT 1 FROM risk_service.cdc_delivery_observation WHERE command_id = :commandId)
                ON CONFLICT (command_id) DO NOTHING
                """)
            .param("topic", position.topic())
            .param("partitionId", position.partition())
            .param("kafkaOffset", position.offset())
            .param("observedAtUnixMs", observation.observedAtUnixMs())
            .param("commandId", observation.eventId())
            .param("messageKey", observation.messageKey())
            .param("payload", observation.payload())
            .param("payloadType", observation.payloadType())
            .param("headersJson", observation.headersJson())
            .param("publishedAtUnixMs", observation.publishedAtUnixMs())
            .update();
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

  private boolean observationExists(UUID commandId) {
    return jdbcClient
        .sql(
            "SELECT EXISTS ("
                + "SELECT 1 FROM risk_service.cdc_delivery_observation "
                + "WHERE command_id = :commandId)")
        .param("commandId", commandId)
        .query(Boolean.class)
        .single();
  }

  /** Matches event content and topic/partition; a retry may have a different Kafka offset. */
  private boolean matchesRecordedEventAndOutbox(CdcDeliveryObservation observation) {
    final DeliveryPosition position = observation.position();
    return jdbcClient
        .sql(
            """
            SELECT EXISTS (
              SELECT 1
              FROM risk_service.cdc_delivery_observation d
              JOIN risk_service.outbox o ON o.command_id = d.command_id
              WHERE d.command_id = :commandId
                AND d.topic = :topic
                AND d.partition_id = :partitionId
                AND d.envelope_sha256 = risk_service.cdc_outbox_envelope_sha256(o)
                AND o.topic = :topic
                AND o.message_key = :messageKey
                AND o.payload = :payload
                AND o.payload_type = :payloadType
                AND o.headers_json = :headersJson
                AND (o.kafka_partition_id IS NULL OR o.kafka_partition_id = :partitionId)
                AND o.created_at_unix_ms = :publishedAtUnixMs
            )
            """)
        .param("commandId", observation.eventId())
        .param("topic", position.topic())
        .param("partitionId", position.partition())
        .param("messageKey", observation.messageKey())
        .param("payload", observation.payload())
        .param("payloadType", observation.payloadType())
        .param("headersJson", observation.headersJson())
        .param("publishedAtUnixMs", observation.publishedAtUnixMs())
        .query(Boolean.class)
        .single();
  }

  @Override
  public CdcDeliverySnapshot refreshLag(String metricName, String topic, long measuredAtUnixMs) {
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
        jdbcClient
            .sql(
                """
                UPDATE risk_service.cdc_delivery_lag
                SET lag_events = :lagEvents, updated_at_unix_ms = :measuredAtUnixMs
                WHERE metric_name = :metricName
                """)
            .param("lagEvents", measured.lagEvents())
            .param("measuredAtUnixMs", measuredAtUnixMs)
            .param("metricName", metricName)
            .update();
    if (updatedRows != 1) {
      throw new IllegalStateException("CDC delivery metric row is missing: " + metricName);
    }
    return measured;
  }

  private void requireRefreshTransaction(String metricName) {
    if (!TransactionSynchronizationManager.isActualTransactionActive()
        || !TransactionSynchronizationManager.hasResource(dataSource)) {
      throw new IllegalStateException(
          "CDC delivery refresh requires a datasource-bound transaction: " + metricName);
    }
    // PostgreSQL READ COMMITTED takes a new snapshot after the row lock is granted.
    // REPEATABLE READ and SERIALIZABLE may retain a snapshot from before the wait.
    final String isolation =
        jdbcClient
            .sql("SELECT current_setting('transaction_isolation')")
            .query(String.class)
            .single();
    if (!"read committed".equals(isolation)) {
      throw new IllegalStateException("CDC delivery refresh requires READ COMMITTED: "
          + metricName);
    }
  }

  private long lockPriorMeasurement(String metricName) {
    // Lock the durable row before measuring, so concurrent replicas cannot commit stale snapshots.
    return jdbcClient
        .sql(
            """
            SELECT updated_at_unix_ms
            FROM risk_service.cdc_delivery_lag
            WHERE metric_name = :metricName
            FOR UPDATE
            """)
        .param("metricName", metricName)
        .query(Long.class)
        .optional()
        .orElseThrow(
            () -> new IllegalStateException("CDC delivery metric row is missing: " + metricName));
  }

  private record BacklogRow(long lagEvents, Long oldestCreatedAt) {}

  private CdcDeliverySnapshot measureBacklog(String topic, long measuredAtUnixMs) {
    final BacklogRow row =
        jdbcClient
            .sql(
                """
                SELECT COUNT(*) AS lag_events, MIN(o.created_at_unix_ms) AS oldest_created_at
                FROM risk_service.outbox o
                LEFT JOIN risk_service.cdc_delivery_observation d ON d.command_id = o.command_id
                WHERE COALESCE(d.topic, o.topic) = :topic
                  AND (d.command_id IS NULL
                    OR d.envelope_sha256 IS DISTINCT FROM risk_service.cdc_outbox_envelope_sha256(o))
                """)
            .param("topic", topic)
            .query(BacklogRow.class)
            .single();
    final long oldestAge =
        row.oldestCreatedAt() == null
            ? 0
            : Math.max(0, measuredAtUnixMs - row.oldestCreatedAt());
    return new CdcDeliverySnapshot(row.lagEvents(), oldestAge);
  }

  private static void requireText(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
  }
}
