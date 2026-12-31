package com.simplematch.accountservice.store;

import static org.assertj.core.api.Assertions.assertThat;

import com.simplematch.accountservice.authority.AccountLifecycleOutbox;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.TimeZone;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

class JdbcAccountOutboxRepositoryTest {
  @DisplayName("JDBC adapter flattens semantic outbox groups into the existing row shape")
  @Test
  void mapsSemanticOutboxToExistingColumns() {
    final DriverManagerDataSource dataSource = dataSource();
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    final UUID eventId = UUID.randomUUID();
    final AccountLifecycleOutbox event =
        new AccountLifecycleOutbox(
            new AccountLifecycleOutbox.EventIdentity(eventId),
            new AccountLifecycleOutbox.Destination("account.lifecycle", "account-1"),
            new AccountLifecycleOutbox.Payload(new byte[] {1, 2}, "event.v1", "{}"),
            new AccountLifecycleOutbox.AggregateReference("reservation", "reservation-1"),
            100L);

    new JdbcAccountOutboxRepository(jdbcTemplate).insert(event);

    assertThat(
            jdbcTemplate.queryForMap(
                "SELECT event_id, topic, message_key, kafka_partition_id, "
                    + "payload, payload_type, headers_json, "
                    + "aggregate_type, aggregate_id, created_at_unix_ms "
                    + "FROM account_service.outbox"))
        .containsEntry("EVENT_ID", eventId)
        .containsEntry("TOPIC", "account.lifecycle")
        .containsEntry("MESSAGE_KEY", "account-1")
        .containsEntry("KAFKA_PARTITION_ID", null)
        .containsEntry("PAYLOAD_TYPE", "event.v1")
        .containsEntry("HEADERS_JSON", "{}")
        .containsEntry("AGGREGATE_TYPE", "reservation")
        .containsEntry("AGGREGATE_ID", "reservation-1")
        .containsEntry("CREATED_AT_UNIX_MS", 100L);
    assertThat(
            jdbcTemplate.queryForObject(
                "SELECT payload FROM account_service.outbox", byte[].class))
        .containsExactly(1, 2);
  }

  @Test
  void preservesAnExplicitKafkaPartition() {
    final DriverManagerDataSource dataSource = dataSource();
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    final AccountLifecycleOutbox event =
        new AccountLifecycleOutbox(
            new AccountLifecycleOutbox.EventIdentity(UUID.randomUUID()),
            new AccountLifecycleOutbox.Destination("account.lifecycle", "account-1", 7),
            new AccountLifecycleOutbox.Payload(new byte[] {3, 4}, "event.v1", "{}"),
            new AccountLifecycleOutbox.AggregateReference("reservation", "reservation-1"),
            100L);

    new JdbcAccountOutboxRepository(jdbcTemplate).insert(event);

    assertThat(jdbcTemplate.queryForObject(
            "SELECT kafka_partition_id FROM account_service.outbox", Integer.class))
        .isEqualTo(7);
  }

  @Test
  @ResourceLock(Resources.TIME_ZONE)
  void storesUtcCreatedAtRegardlessOfJvmDefaultTimeZone() {
    final DriverManagerDataSource dataSource = dataSource();
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
    final UUID eventId = UUID.randomUUID();
    final long createdAtUnixMs = 1_798_693_381_531L;
    final TimeZone previous = TimeZone.getDefault();
    TimeZone.setDefault(TimeZone.getTimeZone("Asia/Taipei"));
    try {
      new JdbcAccountOutboxRepository(jdbcTemplate)
          .insert(
              new AccountLifecycleOutbox(
                  new AccountLifecycleOutbox.EventIdentity(eventId),
                  new AccountLifecycleOutbox.Destination("account.lifecycle", "account-1"),
                  new AccountLifecycleOutbox.Payload(new byte[] {1, 2}, "event.v1", "{}"),
                  new AccountLifecycleOutbox.AggregateReference("reservation", "reservation-1"),
                  createdAtUnixMs));

      final LocalDateTime stored =
          jdbcTemplate.queryForObject(
              "SELECT created_at FROM account_service.outbox WHERE event_id = ?",
              LocalDateTime.class,
              eventId);
      assertThat(stored)
          .isEqualTo(LocalDateTime.ofInstant(Instant.ofEpochMilli(createdAtUnixMs), ZoneOffset.UTC));
    } finally {
      TimeZone.setDefault(previous);
    }
  }

  private DriverManagerDataSource dataSource() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("account-service");
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("account_service")
        .defaultSchema("account_service")
        .locations("classpath:db/migration/account-service")
        .load()
        .migrate();
    return dataSource;
  }
}
