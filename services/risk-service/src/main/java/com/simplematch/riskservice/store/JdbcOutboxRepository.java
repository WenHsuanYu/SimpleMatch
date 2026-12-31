package com.simplematch.riskservice.store;

import com.simplematch.riskservice.outbox.OutboxRecord;
import com.simplematch.riskservice.outbox.OutboxRepository;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;

/** JDBC adapter that stores risk-service outbox rows. */
public final class JdbcOutboxRepository implements OutboxRepository {
  private static final long SESSION_GATE_LOCK_KEY = 0x5249534B_53455353L;
  private static final String INSERT_SQL =
      """
      INSERT INTO risk_service.outbox (
          command_id,
          topic,
          message_key,
          kafka_partition_id,
          payload,
          payload_type,
          headers_json,
          aggregate_type,
          aggregate_id,
          created_at_unix_ms,
          created_at
      ) VALUES (
          :commandId, :topic, :messageKey, :partitionId, :payload, :payloadType,
          :headersJson, :aggregateType, :aggregateId, :createdAtUnixMs, :createdAt
      )
      """;
  private static final String INSERT_IF_ABSENT_SQL =
      INSERT_SQL + " ON CONFLICT (command_id) DO NOTHING";

  private final JdbcClient jdbcClient;

  /** Creates the repository with the risk-service data source. */
  public JdbcOutboxRepository(JdbcTemplate jdbcTemplate) {
    this.jdbcClient = JdbcClient.create(jdbcTemplate);
  }

  @Override
  public void insert(OutboxRecord record) {
    insertRecord(record, INSERT_SQL);
  }

  @Override
  public boolean insertIfAbsent(OutboxRecord record) {
    return insertRecord(record, INSERT_IF_ABSENT_SQL) == 1;
  }

  @Override
  public int insertAllIfAbsent(List<OutboxRecord> records) {
    if (records.isEmpty()) {
      return 0;
    }
    final var batch = jdbcClient.sql(INSERT_IF_ABSENT_SQL).batch();
    for (OutboxRecord record : records) {
      final OutboxRecord.EventInfo eventInfo = record.eventInfo();
      final OutboxRecord.Routing routing = record.routing();
      final OutboxRecord.PayloadEnvelope payloadEnvelope = record.payloadEnvelope();
      final OutboxRecord.AggregateRef aggregateReference = record.aggregateReference();
      batch.entry(
          entry ->
              entry
                  .param("commandId", UUID.fromString(eventInfo.eventId()))
                  .param("topic", routing.topic())
                  .param("messageKey", routing.messageKey())
                  .param("partitionId", routing.kafkaPartitionId())
                  .param("payload", payloadEnvelope.payload())
                  .param("payloadType", payloadEnvelope.payloadType())
                  .param("headersJson", payloadEnvelope.headersJson())
                  .param("aggregateType", aggregateReference.aggregateType())
                  .param("aggregateId", aggregateReference.aggregateId())
                  .param("createdAtUnixMs", eventInfo.createdAtUnixMs())
                  .param("createdAt", utcTimestamp(eventInfo.createdAtUnixMs())));
    }
    int inserted = 0;
    for (int updated : batch.update()) {
      if (updated == 1) {
        inserted++;
      }
    }
    return inserted;
  }

  @Override
  public int countExisting(List<UUID> commandIds) {
    if (commandIds.isEmpty()) {
      return 0;
    }
    return jdbcClient
        .sql(
            """
            SELECT COUNT(DISTINCT command_id) FROM (
                SELECT command_id FROM risk_service.outbox WHERE command_id IN (:commandIds)
                UNION ALL
                SELECT command_id FROM risk_service.cdc_delivery_observation
                WHERE command_id IN (:commandIds)
            ) existing
            """)
        .param("commandIds", commandIds)
        .query(Integer.class)
        .single();
  }

  @Override
  public void lockSessionGate(boolean exclusive) {
    final String sql =
        exclusive
            ? "SELECT pg_advisory_xact_lock(:key)"
            : "SELECT pg_advisory_xact_lock_shared(:key)";
    jdbcClient.sql(sql).param("key", SESSION_GATE_LOCK_KEY).query(Object.class).single();
  }

  private int insertRecord(OutboxRecord record, String sql) {
    final OutboxRecord.EventInfo eventInfo = record.eventInfo();
    final OutboxRecord.Routing routing = record.routing();
    final OutboxRecord.PayloadEnvelope payloadEnvelope = record.payloadEnvelope();
    final OutboxRecord.AggregateRef aggregateReference = record.aggregateReference();

    return jdbcClient
        .sql(sql)
        .param("commandId", UUID.fromString(eventInfo.eventId()))
        .param("topic", routing.topic())
        .param("messageKey", routing.messageKey())
        .param("partitionId", routing.kafkaPartitionId())
        .param("payload", payloadEnvelope.payload())
        .param("payloadType", payloadEnvelope.payloadType())
        .param("headersJson", payloadEnvelope.headersJson())
        .param("aggregateType", aggregateReference.aggregateType())
        .param("aggregateId", aggregateReference.aggregateId())
        .param("createdAtUnixMs", eventInfo.createdAtUnixMs())
        .param("createdAt", utcTimestamp(eventInfo.createdAtUnixMs()))
        .update();
  }

  private static LocalDateTime utcTimestamp(long unixMs) {
    return LocalDateTime.ofInstant(Instant.ofEpochMilli(unixMs), ZoneOffset.UTC);
  }
}
