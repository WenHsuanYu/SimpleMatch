package com.simplematch.riskservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.riskservice.cdc.CdcDeliveryEnvelope;
import com.simplematch.riskservice.cdc.CdcDeliveryObservation;
import com.simplematch.riskservice.cdc.CdcDeliveryObservationResult;
import com.simplematch.riskservice.cdc.CdcDeliverySnapshot;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.support.TransactionTemplate;

class JdbcCdcDeliveryProgressStoreTest {
  private static final UUID DELIVERED =
      UUID.fromString("01990f4a-ff80-7c2c-b71c-33caa9b271d2");
  private static final UUID PENDING =
      UUID.fromString("01990f4a-ff80-7c2c-b71c-33caa9b271d3");
  private static final String PAYLOAD_TYPE =
      "simplematch.matching.runtime.v1.MatchingCommand";
  private static final String HEADERS_JSON = "{\"trace-id\":\"cdc-test\"}";
  private static final byte[] PAYLOAD = {1, 2, 3};

  private JdbcTemplate jdbc;
  private JdbcCdcDeliveryProgressStore store;
  private TransactionTemplate transactions;

  @BeforeEach
  void setUp() {
    final DriverManagerDataSource dataSource = PostgresTestDatabase.create("risk-service");
    Flyway.configure().dataSource(dataSource).schemas("risk_service")
        .defaultSchema("risk_service").locations("classpath:db/migration/risk-service")
        .load().migrate();
    jdbc = new JdbcTemplate(dataSource);
    store = new JdbcCdcDeliveryProgressStore(jdbc);
    transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
  }

  @Test
  @DisplayName("derives lag from Risk outbox rows missing an exact Kafka observation")
  void derivesLagFromRiskOutboxRowsMissingAnExactKafkaObservation() {
    insertOutbox(DELIVERED, 1_700_000_001_000L, 2);
    insertOutbox(PENDING, 1_700_000_002_000L, 4);
    assertThat(store.observe(observation(
        DELIVERED, 2, 3_000_000_000L, 1_700_000_001_000L, 1_700_000_003_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    final var snapshot = refresh(1_700_000_005_000L);

    assertThat(snapshot.lagEvents()).isEqualTo(1);
    assertThat(snapshot.oldestUndeliveredAgeMillis()).isEqualTo(3_000);
    assertThat(jdbc.queryForObject(
            "SELECT updated_at_unix_ms FROM risk_service.cdc_delivery_lag WHERE metric_name = ?",
            Long.class,
            "matching.commands"))
        .isEqualTo(1_700_000_005_000L);
  }

  @Test
  @DisplayName("returns to zero after the pending outbox event is observed")
  void returnsToZeroAfterThePendingOutboxEventIsObserved() {
    insertOutbox(PENDING, 2_000L, 4);
    assertThat(refresh(5_000L).lagEvents())
        .isEqualTo(1);

    assertThat(store.observe(observation(PENDING, 4, 18, 2_000L, 5_500L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    final var recovered = refresh(6_000L);
    assertThat(recovered.lagEvents()).isZero();
    assertThat(recovered.oldestUndeliveredAgeMillis()).isZero();
  }

  @Test
  @DisplayName("rejects refresh when the configured metric row is missing")
  void rejectsRefreshWhenTheConfiguredMetricRowIsMissing() {
    jdbc.update("DELETE FROM risk_service.cdc_delivery_lag WHERE metric_name = ?", "matching.commands");

    assertThatThrownBy(() -> refresh(5_000L))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("matching.commands");
  }

  @Test
  @DisplayName("ignores Kafka records that do not belong to the Risk outbox")
  void ignoresKafkaRecordsThatDoNotBelongToTheRiskOutbox() {
    assertThat(
            store.observe(
                new CdcDeliveryObservation(
                    new CdcDeliveryEnvelope(
                        UUID.fromString("01990f4a-ff80-7c2c-b71c-33caa9b271d4"),
                        "unknown-key",
                        PAYLOAD,
                        PAYLOAD_TYPE,
                        HEADERS_JSON,
                        3_000),
                    new DeliveryPosition("matching.commands", 1, 9),
                    3_000)))
        .isEqualTo(CdcDeliveryObservationResult.NOT_CORRELATED);

    assertThat(jdbc.queryForObject(
            "SELECT COUNT(*) FROM risk_service.cdc_delivery_observation", Long.class))
        .isZero();
  }

  @Test
  @DisplayName("deduplicates repeated Kafka observations by event identity")
  void deduplicatesRepeatedKafkaObservationsByEventIdentity() {
    insertOutbox(DELIVERED, 1_000L, 2);
    final CdcDeliveryObservation observation = observation(DELIVERED, 2, 14, 1_000L, 3_000L);

    assertThat(store.observe(observation)).isEqualTo(CdcDeliveryObservationResult.RECORDED);
    assertThat(store.observe(observation))
        .isEqualTo(CdcDeliveryObservationResult.ALREADY_RECORDED);

    assertThat(jdbc.queryForObject(
            "SELECT COUNT(*) FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            Long.class,
            DELIVERED))
        .isEqualTo(1);
  }

  @Test
  @DisplayName("accepts the same outbox event redelivered at a later Kafka offset")
  void acceptsTheSameOutboxEventRedeliveredAtALaterKafkaOffset() {
    insertOutbox(DELIVERED, 1_000L, 2);

    assertThat(store.observe(observation(DELIVERED, 2, 14, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);
    assertThat(store.observe(observation(DELIVERED, 2, 19, 1_000L, 4_000L)))
        .isEqualTo(CdcDeliveryObservationResult.ALREADY_RECORDED);

    assertThat(jdbc.queryForObject(
            "SELECT COUNT(*) FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            Long.class,
            DELIVERED))
        .isEqualTo(1);
    assertThat(jdbc.queryForObject(
            "SELECT kafka_offset FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            Long.class,
            DELIVERED))
        .isEqualTo(14L);
  }

  @Test
  @DisplayName("a changed outbox cannot redefine the first observed event envelope")
  void changedOutboxCannotRedefineTheFirstObservedEventEnvelope() {
    insertOutbox(DELIVERED, 1_000L, 2);
    assertThat(store.observe(observation(DELIVERED, 2, 14L, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    final byte[] changedPayload = {9, 8, 7};
    assertThat(jdbc.update(
            "UPDATE risk_service.outbox SET payload = ? WHERE event_id = ?",
            changedPayload, DELIVERED))
        .isEqualTo(1);

    final CdcDeliveryObservation changedDelivery = new CdcDeliveryObservation(
        new CdcDeliveryEnvelope(
            DELIVERED, DELIVERED.toString(), changedPayload, PAYLOAD_TYPE, HEADERS_JSON, 1_000L),
        new DeliveryPosition("matching.commands", 2, 19L), 4_000L);
    assertThat(store.observe(changedDelivery)).isEqualTo(CdcDeliveryObservationResult.CONFLICT);
    assertThat(jdbc.queryForObject(
            "SELECT kafka_offset FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            Long.class, DELIVERED))
        .isEqualTo(14L);
    assertThat(refresh(5_000L).lagEvents())
        .isEqualTo(1);
  }

  @Test
  @DisplayName("a changed source topic remains attributed to its first observed topic")
  void changedOutboxTopicRemainsInFirstObservedBacklog() {
    insertOutbox(DELIVERED, 1_000L, 2);
    assertThat(store.observe(observation(DELIVERED, 2, 14L, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);
    assertThat(jdbc.update(
            "UPDATE risk_service.outbox SET topic = ? WHERE event_id = ?",
            "other.commands", DELIVERED))
        .isEqualTo(1);
    assertThat(store.observe(observation(DELIVERED, 2, 19L, 1_000L, 4_000L)))
        .isEqualTo(CdcDeliveryObservationResult.CONFLICT);
    assertThat(refresh(5_000L).lagEvents())
        .isEqualTo(1);
  }

  @Test
  @DisplayName("a changed outbox creation timestamp cannot redefine the first published event")
  void changedOutboxTimestampCannotRedefineFirstObservation() {
    insertOutbox(DELIVERED, 1_000L, 2);
    assertThat(store.observe(observation(DELIVERED, 2, 14L, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    assertThat(jdbc.update(
            "UPDATE risk_service.outbox SET created_at = created_at + INTERVAL '1 second' "
                + "WHERE event_id = ?", DELIVERED))
        .isEqualTo(1);
    assertThat(store.observe(observation(DELIVERED, 2, 19L, 1_000L, 4_000L)))
        .isEqualTo(CdcDeliveryObservationResult.CONFLICT);
  }

  @Test
  @DisplayName("a changed outbox aggregate cannot redefine the first confirmed record")
  void changedOutboxAggregateCannotRedefineFirstObservation() {
    insertOutbox(DELIVERED, 1_000L, 2);
    assertThat(store.observe(observation(DELIVERED, 2, 14L, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    assertThat(jdbc.update(
            "UPDATE risk_service.outbox SET aggregate_id = ? WHERE event_id = ?",
            "changed-aggregate", DELIVERED))
        .isEqualTo(1);
    assertThat(store.observe(observation(DELIVERED, 2, 19L, 1_000L, 4_000L)))
        .isEqualTo(CdcDeliveryObservationResult.CONFLICT);
  }

  @Test
  @DisplayName("the first persisted observation cannot be rewritten by ordinary SQL")
  void firstPersistedObservationCannotBeRewritten() {
    insertOutbox(DELIVERED, 1_000L, 2);
    assertThat(store.observe(observation(DELIVERED, 2, 14L, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    assertThatThrownBy(() -> jdbc.update(
            "UPDATE risk_service.cdc_delivery_observation "
                + "SET envelope_sha256 = decode(repeat('00', 32), 'hex') WHERE event_id = ?",
            DELIVERED))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(() -> jdbc.update(
            "DELETE FROM risk_service.cdc_delivery_observation WHERE event_id = ?", DELIVERED))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(() -> jdbc.execute(
            "TRUNCATE risk_service.cdc_delivery_observation"))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(() -> jdbc.update(
            "DELETE FROM risk_service.outbox WHERE event_id = ?", DELIVERED))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThat(jdbc.queryForObject(
            "SELECT kafka_offset FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            Long.class, DELIVERED))
        .isEqualTo(14L);
  }

  @Test
  @DisplayName("an outbox without an assigned partition uses the first observed Kafka partition")
  void nullOutboxPartitionRetainsTheFirstObservedKafkaPartition() {
    insertOutbox(DELIVERED, 1_000L, null);

    assertThat(store.observe(observation(DELIVERED, 4, 14L, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);
    assertThat(store.observe(observation(DELIVERED, 4, 19L, 1_000L, 4_000L)))
        .isEqualTo(CdcDeliveryObservationResult.ALREADY_RECORDED);
    assertThat(store.observe(observation(DELIVERED, 3, 20L, 1_000L, 5_000L)))
        .isEqualTo(CdcDeliveryObservationResult.CONFLICT);

    assertThat(jdbc.queryForObject(
            "SELECT partition_id FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            Integer.class, DELIVERED))
        .isEqualTo(4);
    assertThat(jdbc.queryForObject(
            "SELECT kafka_offset FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            Long.class, DELIVERED))
        .isEqualTo(14L);
  }

  @Test
  @DisplayName("migration preserves earlier observations and backfills their first-envelope evidence")
  void migrationBackfillsExistingCdcObservations() {
    final DriverManagerDataSource oldDataSource = PostgresTestDatabase.create("risk-service");
    Flyway.configure().dataSource(oldDataSource).schemas("risk_service")
        .defaultSchema("risk_service").locations("classpath:db/migration/risk-service")
        .target("15").load().migrate();
    final JdbcTemplate prior = new JdbcTemplate(oldDataSource);
    prior.update(
        "INSERT INTO risk_service.outbox (event_id, topic, message_key, kafka_partition_id, "
            + "payload, payload_type, headers_json, created_at_unix_ms, aggregate_type, "
            + "aggregate_id, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        DELIVERED, "matching.commands", DELIVERED.toString(), 2, PAYLOAD,
        PAYLOAD_TYPE, HEADERS_JSON, 1_000L, "risk_submission", DELIVERED.toString(),
        Timestamp.from(Instant.ofEpochMilli(1_000L)));
    prior.update(
        "INSERT INTO risk_service.cdc_delivery_observation "
            + "(event_id, topic, partition_id, kafka_offset, observed_at_unix_ms) "
            + "VALUES (?, ?, ?, ?, ?)",
        DELIVERED, "matching.commands", 2, 14L, 3_000L);

    Flyway.configure().dataSource(oldDataSource).schemas("risk_service")
        .defaultSchema("risk_service").locations("classpath:db/migration/risk-service")
        .load().migrate();
    assertThat(prior.queryForObject(
            "SELECT octet_length(envelope_sha256) FROM risk_service.cdc_delivery_observation "
                + "WHERE event_id = ?", Integer.class, DELIVERED))
        .isEqualTo(32);
    final JdbcCdcDeliveryProgressStore migrated = new JdbcCdcDeliveryProgressStore(prior);
    assertThat(migrated.observe(observation(DELIVERED, 2, 19L, 1_000L, 4_000L)))
        .isEqualTo(CdcDeliveryObservationResult.ALREADY_RECORDED);

    prior.update("UPDATE risk_service.outbox SET payload = ? WHERE event_id = ?",
        new byte[] {9, 8, 7}, DELIVERED);
    final CdcDeliveryObservation changedDelivery = new CdcDeliveryObservation(
        new CdcDeliveryEnvelope(DELIVERED, DELIVERED.toString(), new byte[] {9, 8, 7},
            PAYLOAD_TYPE, HEADERS_JSON, 1_000L),
        new DeliveryPosition("matching.commands", 2, 20L), 5_000L);
    assertThat(migrated.observe(changedDelivery)).isEqualTo(CdcDeliveryObservationResult.CONFLICT);
  }

  @Test
  @DisplayName("rejects a duplicate event whose payload changed")
  void rejectsDuplicateEventWhosePayloadChanged() {
    insertOutbox(DELIVERED, 1_000L, 2);
    assertThat(store.observe(observation(DELIVERED, 2, 14, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    assertThat(
            store.observe(
                new CdcDeliveryObservation(
                    new CdcDeliveryEnvelope(
                        DELIVERED,
                        DELIVERED.toString(),
                        new byte[] {9},
                        PAYLOAD_TYPE,
                        HEADERS_JSON,
                        1_000L),
                    new DeliveryPosition("matching.commands", 2, 15),
                    4_000L)))
        .isEqualTo(CdcDeliveryObservationResult.CONFLICT);

    assertThat(jdbc.queryForObject(
            "SELECT COUNT(*) FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
            Long.class,
            DELIVERED))
        .isEqualTo(1);
  }

  @Test
  @DisplayName("rejects a duplicate outbox event with a different topic or partition")
  void rejectsDuplicateEventWithDifferentTopicOrPartition() {
    insertOutbox(DELIVERED, 1_000L, 2);
    assertThat(store.observe(observation(DELIVERED, 2, 14, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    final CdcDeliveryEnvelope envelope = observation(DELIVERED, 2, 19, 1_000L, 4_000L).envelope();
    assertThat(store.observe(new CdcDeliveryObservation(
            envelope, new DeliveryPosition("other.commands", 2, 19), 4_000L)))
        .isEqualTo(CdcDeliveryObservationResult.CONFLICT);
    assertThat(store.observe(new CdcDeliveryObservation(
            envelope, new DeliveryPosition("matching.commands", 3, 19), 4_000L)))
        .isEqualTo(CdcDeliveryObservationResult.CONFLICT);
  }

  @Test
  @DisplayName("rejects a replay when the outbox envelope is not identical")
  void rejectsReplayWhenTheOutboxEnvelopeIsNotIdentical() {
    insertOutbox(DELIVERED, 1_000L, 2);
    assertThat(store.observe(observation(DELIVERED, 2, 14, 1_000L, 3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.RECORDED);

    final List<CdcDeliveryEnvelope> mismatchedEnvelopes = List.of(
        new CdcDeliveryEnvelope(DELIVERED, "wrong-key", PAYLOAD, PAYLOAD_TYPE, HEADERS_JSON, 1_000L),
        new CdcDeliveryEnvelope(DELIVERED, DELIVERED.toString(), new byte[] {9},
            PAYLOAD_TYPE, HEADERS_JSON, 1_000L),
        new CdcDeliveryEnvelope(DELIVERED, DELIVERED.toString(), PAYLOAD,
            "wrong.type", HEADERS_JSON, 1_000L),
        new CdcDeliveryEnvelope(DELIVERED, DELIVERED.toString(), PAYLOAD,
            PAYLOAD_TYPE, "{\"wrong\":true}", 1_000L),
        new CdcDeliveryEnvelope(DELIVERED, DELIVERED.toString(), PAYLOAD,
            PAYLOAD_TYPE, HEADERS_JSON, 2_000L));
    for (CdcDeliveryEnvelope mismatched : mismatchedEnvelopes) {
      assertThat(store.observe(new CdcDeliveryObservation(
              mismatched, new DeliveryPosition("matching.commands", 2, 19), 4_000L)))
          .isEqualTo(CdcDeliveryObservationResult.CONFLICT);
    }
  }

  @Test
  @DisplayName("does not clear lag when an identity carries mismatched event metadata")
  void doesNotClearLagWhenIdentityCarriesMismatchedEventMetadata() {
    insertOutbox(DELIVERED, 1_000L, 2);

    assertThat(
            store.observe(
                new CdcDeliveryObservation(
                    new CdcDeliveryEnvelope(
                        DELIVERED,
                        "wrong-key",
                        new byte[] {9},
                        "wrong.type",
                        "{\"wrong\":true}",
                        9_000L),
                    new DeliveryPosition("matching.commands", 2, 14),
                    3_000L)))
        .isEqualTo(CdcDeliveryObservationResult.NOT_CORRELATED);

    assertThat(jdbc.queryForObject(
            "SELECT COUNT(*) FROM risk_service.cdc_delivery_observation", Long.class))
        .isZero();
    assertThat(refresh(5_000L).lagEvents())
        .isEqualTo(1);
  }

  private CdcDeliverySnapshot refresh(long measuredAtUnixMs) {
    return Objects.requireNonNull(transactions.execute(status ->
        store.refresh("matching.commands", "matching.commands", measuredAtUnixMs)));
  }

  private CdcDeliveryObservation observation(
      UUID eventId, int partition, long offset, long publishedAtUnixMs, long observedAtUnixMs) {
    return new CdcDeliveryObservation(
        new CdcDeliveryEnvelope(
            eventId,
            eventId.toString(),
            PAYLOAD,
            PAYLOAD_TYPE,
            HEADERS_JSON,
            publishedAtUnixMs),
        new DeliveryPosition("matching.commands", partition, offset),
        observedAtUnixMs);
  }

  private void insertOutbox(UUID eventId, long createdAtUnixMs, Integer partition) {
    jdbc.update(
        "INSERT INTO risk_service.outbox ("
            + "event_id, topic, message_key, kafka_partition_id, payload, payload_type, "
            + "headers_json, created_at_unix_ms, aggregate_type, aggregate_id, created_at) "
            + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        eventId,
        "matching.commands",
        eventId.toString(),
        partition,
        PAYLOAD,
        PAYLOAD_TYPE,
        HEADERS_JSON,
        createdAtUnixMs,
        "risk_submission",
        eventId.toString(),
        Timestamp.from(Instant.ofEpochMilli(createdAtUnixMs)));
  }
}
