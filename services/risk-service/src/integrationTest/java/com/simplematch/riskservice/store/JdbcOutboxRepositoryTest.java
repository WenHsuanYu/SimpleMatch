package com.simplematch.riskservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.proto.v1.matching.MatchingCommand;
import com.simplematch.riskservice.outbox.OutboxRecord;
import com.simplematch.riskservice.outbox.OutboxRepository;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.TimeZone;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.jdbc.JdbcTestUtils;

class JdbcOutboxRepositoryTest {
  private static final String EVENT_ID_ONE = "00000000-0000-7000-8000-000000000001";
  private static final String EVENT_ID_TWO = "00000000-0000-7000-8000-000000000002";

  private JdbcTemplate jdbcTemplate;
  private OutboxRepository repository;

  @BeforeEach
  void setUp() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("risk-service");
    jdbcTemplate = new JdbcTemplate(dataSource);
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("risk_service")
        .defaultSchema("risk_service")
        .locations("classpath:db/migration/risk-service")
        .load()
        .migrate();
    repository = new JdbcOutboxRepository(jdbcTemplate);
  }

  @Test
  void insertsOutboxRecord() {
    final OutboxRecord record = outboxRecord(EVENT_ID_ONE);

    repository.insert(record);

    final OutboxRecord stored =
        jdbcTemplate.queryForObject(
            """
            SELECT command_id, topic, message_key, kafka_partition_id, payload, payload_type, headers_json,
                   aggregate_type, aggregate_id, created_at_unix_ms
            FROM outbox
            WHERE command_id = ?
            """,
            (resultSet, rowNum) ->
                OutboxRecord.create(
                    new OutboxRecord.EventInfo(
                        resultSet.getObject("command_id", UUID.class).toString(),
                        resultSet.getLong("created_at_unix_ms")),
                    OutboxRecord.Routing.of(
                        resultSet.getString("topic"),
                        resultSet.getString("message_key"),
                        resultSet.getObject("kafka_partition_id", Integer.class)),
                    new OutboxRecord.PayloadEnvelope(
                        resultSet.getBytes("payload"),
                        resultSet.getString("payload_type"),
                        resultSet.getString("headers_json")),
                    new OutboxRecord.AggregateRef(
                        resultSet.getString("aggregate_type"),
                        resultSet.getString("aggregate_id"))),
            UUID.fromString(record.eventInfo().eventId()));

    assertThat(stored.eventInfo()).isEqualTo(record.eventInfo());
    assertThat(stored.routing()).isEqualTo(record.routing());
    assertThat(stored.payloadEnvelope()).isEqualTo(record.payloadEnvelope());
    assertThat(stored.aggregateReference()).isEqualTo(record.aggregateReference());
  }

  @Test
  void throwsDuplicateKeyWhenEventIdAlreadyExists() {
    final OutboxRecord record = outboxRecord(EVENT_ID_ONE);
    repository.insert(record);

    assertThatThrownBy(() -> repository.insert(outboxRecord(EVENT_ID_ONE)))
        .isInstanceOf(DuplicateKeyException.class);
    assertThat(countRows("outbox")).isEqualTo(1);
  }

  @Test
  @ResourceLock(Resources.TIME_ZONE)
  void storesUtcCreatedAtRegardlessOfJvmDefaultTimeZone() {
    final long singleUnixMs = 1_798_693_381_531L;
    final long batchUnixMs = 1_798_693_381_999L;
    final TimeZone previous = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Asia/Taipei"));
    try {
      repository.insert(outboxRecord(EVENT_ID_ONE, singleUnixMs));
      assertThat(repository.insertAllIfAbsent(List.of(outboxRecord(EVENT_ID_TWO, batchUnixMs))))
          .isEqualTo(1);

      assertThat(readCreatedAt(EVENT_ID_ONE))
          .isEqualTo(LocalDateTime.ofInstant(Instant.ofEpochMilli(singleUnixMs), ZoneOffset.UTC));
      assertThat(readCreatedAt(EVENT_ID_TWO))
          .isEqualTo(LocalDateTime.ofInstant(Instant.ofEpochMilli(batchUnixMs), ZoneOffset.UTC));
    } finally {
      TimeZone.setDefault(previous);
    }
  }

  private LocalDateTime readCreatedAt(String eventId) {
    return jdbcTemplate.queryForObject(
        "SELECT created_at FROM outbox WHERE command_id = ?",
        LocalDateTime.class,
        UUID.fromString(eventId));
  }

  private OutboxRecord outboxRecord(String eventId) {
    return outboxRecord(eventId, 100L);
  }

  private OutboxRecord outboxRecord(String eventId, long createdAtUnixMs) {
    return OutboxRecord.create(
        new OutboxRecord.EventInfo(eventId, createdAtUnixMs),
        OutboxRecord.Routing.withPartition("matching.commands", "2330", 7),
        new OutboxRecord.PayloadEnvelope(
            new byte[] {1, 2, 3},
            MatchingCommand.getDescriptor().getFullName(),
            "{\"command_id\":\"" + eventId + "\"}"),
        new OutboxRecord.AggregateRef("order_admission", "O-C1"));
  }

  private int countRows(String tableName) {
    return JdbcTestUtils.countRowsInTable(jdbcTemplate, tableName);
  }
}
