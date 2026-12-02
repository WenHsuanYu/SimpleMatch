package com.simplematch.riskservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.config.delivery.DeliveryPosition;
import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.riskservice.cdc.CdcDeliveryEnvelope;
import com.simplematch.riskservice.cdc.CdcDeliveryObservation;
import com.simplematch.riskservice.cdc.CdcDeliveryObservationResult;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

class RiskServiceFlywayMigrationTest {

  @DisplayName("runtime cannot rewrite a committed Risk outbox event before first observation")
  @Test
  void runtimeCannotRewriteCommittedOutboxBeforeObservation() throws Exception {
    final DriverManagerDataSource owner = newDataSource();
    migrate(owner);
    final DriverManagerDataSource runtime = runtimeLogin(owner);
    final JdbcTemplate writer = new JdbcTemplate(runtime);
    final JdbcTemplate reader = new JdbcTemplate(owner);
    assertThat(writer.queryForObject("SELECT current_user", String.class))
        .isEqualTo("risk_service_runtime");
    final UUID eventId = UUID.randomUUID();
    assertThat(writer.update("""
        INSERT INTO risk_service.outbox (
          event_id, topic, message_key, kafka_partition_id, payload, payload_type, headers_json,
          aggregate_type, aggregate_id, created_at_unix_ms, created_at
        ) VALUES (?, 'matching.commands', 'order-1', NULL, decode('0102', 'hex'), 'event', '{}',
          'risk_submission', 'order-1', 1, TIMESTAMP '1970-01-01 00:00:00.001')
        """, eventId)).isOne();
    assertThat(reader.queryForObject(
        "SELECT count(*) FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
        Integer.class, eventId)).isZero();

    assertThatThrownBy(() -> {
      try (var connection = runtime.getConnection();
          var mutation = connection.prepareStatement(
              "UPDATE risk_service.outbox SET payload = decode('ff', 'hex') WHERE event_id = ?")) {
        mutation.setObject(1, eventId);
        mutation.executeUpdate();
      }
    }).isInstanceOf(SQLException.class)
        .satisfies(error -> assertThat(((SQLException) error).getSQLState()).isEqualTo("42501"));
    assertThat(reader.queryForObject(
        "SELECT encode(payload, 'hex') FROM risk_service.outbox WHERE event_id = ?",
        String.class, eventId)).isEqualTo("0102");
  }

  @DisplayName("runtime cannot delete or truncate a committed unobserved Outbox event")
  @Test
  void runtimeCannotDeleteOrTruncateCommittedOutboxBeforeObservation() {
    final DriverManagerDataSource owner = newDataSource();
    migrate(owner);
    final JdbcTemplate runtime = new JdbcTemplate(runtimeLogin(owner));
    final JdbcTemplate auditor = new JdbcTemplate(owner);
    final UUID eventId = UUID.randomUUID();
    assertThat(runtime.update("""
        INSERT INTO risk_service.outbox (
          event_id, topic, message_key, kafka_partition_id, payload, payload_type, headers_json,
          aggregate_type, aggregate_id, created_at_unix_ms, created_at
        ) VALUES (?, 'matching.commands', 'order-2', 0, decode('abcd', 'hex'), 'event', '{}',
          'risk_submission', 'order-2', 2, TIMESTAMP '1970-01-01 00:00:00.002')
        """, eventId)).isOne();
    final String baseline = auditor.queryForObject("""
        SELECT encode(risk_service.cdc_outbox_envelope_sha256(o), 'hex')
        FROM risk_service.outbox o WHERE event_id = ?
        """, String.class, eventId);
    assertThat(runtime.queryForObject(
        "SELECT has_table_privilege(current_user, 'risk_service.outbox', 'TRUNCATE')",
        Boolean.class)).isFalse();
    assertThatThrownBy(() -> runtime.update(
        "DELETE FROM risk_service.outbox WHERE event_id = ?", eventId))
        .hasRootCauseInstanceOf(SQLException.class)
        .satisfies(error -> assertThat(
            ((SQLException) org.springframework.core.NestedExceptionUtils.getMostSpecificCause(error))
                .getSQLState()).isEqualTo("42501"));
    assertThatThrownBy(() -> runtime.execute("TRUNCATE risk_service.outbox CASCADE"))
        .hasRootCauseInstanceOf(SQLException.class)
        .satisfies(error -> assertThat(
            ((SQLException) org.springframework.core.NestedExceptionUtils.getMostSpecificCause(error))
                .getSQLState()).isEqualTo("42501"));
    assertThatThrownBy(() -> runtime.update("""
        MERGE INTO risk_service.outbox dst
        USING (SELECT ?::uuid AS event_id) src ON dst.event_id = src.event_id
        WHEN MATCHED THEN UPDATE SET payload = decode('eeee', 'hex')
        """, eventId)).hasRootCauseInstanceOf(SQLException.class)
        .satisfies(error -> assertThat(
            ((SQLException) org.springframework.core.NestedExceptionUtils.getMostSpecificCause(error))
                .getSQLState()).isEqualTo("42501"));
    assertThat(auditor.queryForObject("""
        SELECT encode(risk_service.cdc_outbox_envelope_sha256(o), 'hex')
        FROM risk_service.outbox o WHERE event_id = ?
        """, String.class, eventId)).isEqualTo(baseline);
    assertThat(auditor.queryForObject(
        "SELECT count(*) FROM risk_service.cdc_delivery_observation WHERE event_id = ?",
        Integer.class, eventId)).isZero();
  }

  @DisplayName("risk runtime has no schema CREATE or owner role membership")
  @Test
  void riskRuntimeCannotAcquireSchemaOwnerAuthority() {
    final DriverManagerDataSource owner = newDataSource();
    migrate(owner);
    final JdbcTemplate runtime = new JdbcTemplate(runtimeLogin(owner));
    assertThat(runtime.queryForObject("SELECT current_user", String.class))
        .isEqualTo("risk_service_runtime");
    assertThat(runtime.queryForObject(
        "SELECT has_schema_privilege(current_user, 'risk_service', 'CREATE')",
        Boolean.class)).isFalse();
    assertThat(runtime.queryForObject(
        "SELECT has_table_privilege(current_user, 'risk_service.outbox', 'INSERT')",
        Boolean.class)).isTrue();
    assertThat(runtime.queryForObject(
        "SELECT has_table_privilege(current_user, 'risk_service.outbox', 'UPDATE')",
        Boolean.class)).isFalse();
    assertThat(runtime.queryForObject("""
        SELECT count(*) FROM pg_auth_members
        WHERE member = (SELECT oid FROM pg_roles WHERE rolname = current_user)
        """, Integer.class)).isZero();
    assertThat(runtime.queryForObject("""
        SELECT count(*) FROM pg_proc p
        WHERE p.pronamespace = 'risk_service'::regnamespace AND p.prosecdef
          AND has_function_privilege(current_user, p.oid, 'EXECUTE')
        """, Integer.class)).isZero();
    assertThatThrownBy(() -> runtime.execute("ALTER TABLE risk_service.outbox ADD COLUMN forbidden int"))
        .hasRootCauseInstanceOf(SQLException.class)
        .satisfies(error -> assertThat(
            ((SQLException) org.springframework.core.NestedExceptionUtils.getMostSpecificCause(error))
                .getSQLState()).isEqualTo("42501"));
  }

  @DisplayName("journal and outbox stay atomic under the restricted runtime login")
  @Test
  void restrictedRuntimePreservesJournalOutboxAtomicity() {
    final DriverManagerDataSource owner = newDataSource();
    migrate(owner);
    final DriverManagerDataSource runtime = runtimeLogin(owner);
    final JdbcTemplate writer = new JdbcTemplate(runtime);
    final JdbcTemplate auditor = new JdbcTemplate(owner);
    final TransactionTemplate transaction = new TransactionTemplate(
        new DataSourceTransactionManager(runtime));
    final UUID rejectedCommand = UUID.randomUUID();
    final UUID rejectedEvent = UUID.randomUUID();

    assertThatThrownBy(() -> transaction.executeWithoutResult(ignored -> {
      appendJournalAndOutbox(writer, rejectedCommand, rejectedEvent);
      writer.update("UPDATE risk_service.outbox SET payload = decode('ff', 'hex') "
          + "WHERE event_id = ?", rejectedEvent);
    })).hasRootCauseInstanceOf(SQLException.class)
        .satisfies(error -> assertThat(
            ((SQLException) org.springframework.core.NestedExceptionUtils.getMostSpecificCause(error))
                .getSQLState()).isEqualTo("42501"));
    assertThat(auditor.queryForObject(
        "SELECT count(*) FROM risk_service.admission_journal WHERE command_id = ?",
        Integer.class, rejectedCommand)).isZero();
    assertThat(auditor.queryForObject(
        "SELECT count(*) FROM risk_service.outbox WHERE event_id = ?",
        Integer.class, rejectedEvent)).isZero();

    final UUID committedCommand = UUID.randomUUID();
    final UUID committedEvent = UUID.randomUUID();
    transaction.executeWithoutResult(ignored ->
        appendJournalAndOutbox(writer, committedCommand, committedEvent));
    assertThat(auditor.queryForObject(
        "SELECT count(*) FROM risk_service.admission_journal WHERE command_id = ?",
        Integer.class, committedCommand)).isOne();
    assertThat(auditor.queryForObject(
        "SELECT count(*) FROM risk_service.outbox WHERE event_id = ?",
        Integer.class, committedEvent)).isOne();
  }

  @DisplayName("upgrading pre-V8 Outbox rows preserves timestamps before granting append-only runtime access")
  @Test
  void upgradingExistingOutboxRetainsHistoricalTimestampAndRestrictsRuntime() {
    final DriverManagerDataSource owner = newDataSource();
    final Flyway flyway = Flyway.configure().dataSource(owner).schemas("risk_service")
        .defaultSchema("risk_service").locations("classpath:db/migration/risk-service")
        .target("1").load();
    flyway.migrate();
    final JdbcTemplate auditor = new JdbcTemplate(owner);
    final UUID eventId = UUID.randomUUID();
    assertThat(auditor.update("""
        INSERT INTO risk_service.outbox (
          event_id, topic, message_key, kafka_partition_id, payload, payload_type, headers_json,
          aggregate_type, aggregate_id, created_at_unix_ms
        ) VALUES (?, 'matching.commands', 'legacy', 0, decode('cafe', 'hex'), 'event', '{}',
          'risk_submission', 'legacy', 1234)
        """, eventId)).isOne();

    migrate(owner);
    final JdbcTemplate runtime = new JdbcTemplate(runtimeLogin(owner));
    assertThat(auditor.queryForObject(
        "SELECT round(extract(epoch from created_at) * 1000)::bigint "
            + "FROM risk_service.outbox WHERE event_id = ?", Long.class, eventId))
        .isEqualTo(1234L);
    assertThat(auditor.queryForObject(
        "SELECT encode(payload, 'hex') FROM risk_service.outbox WHERE event_id = ?",
        String.class, eventId)).isEqualTo("cafe");
    assertThatThrownBy(() -> runtime.update(
        "DELETE FROM risk_service.outbox WHERE event_id = ?", eventId))
        .hasRootCauseInstanceOf(SQLException.class)
        .satisfies(error -> assertThat(
            ((SQLException) org.springframework.core.NestedExceptionUtils.getMostSpecificCause(error))
                .getSQLState()).isEqualTo("42501"));
    assertThat(auditor.queryForObject(
        "SELECT count(*) FROM risk_service.outbox WHERE event_id = ?", Integer.class, eventId))
        .isOne();
  }

  @DisplayName("V15 observed Kafka position and V16 fingerprint survive V17 runtime grants")
  @Test
  void upgradingExistingObservationRetainsKafkaPositionAndRuntimeReplay() {
    final DriverManagerDataSource owner = newDataSource();
    Flyway.configure().dataSource(owner).schemas("risk_service")
        .defaultSchema("risk_service").locations("classpath:db/migration/risk-service")
        .target("15").load().migrate();
    final JdbcTemplate auditor = new JdbcTemplate(owner);
    final UUID eventId = UUID.randomUUID();
    final byte[] payload = {1, 2, 3};
    assertThat(auditor.update("""
        INSERT INTO risk_service.outbox (
          event_id, topic, message_key, kafka_partition_id, payload, payload_type, headers_json,
          aggregate_type, aggregate_id, created_at_unix_ms, created_at
        ) VALUES (?, 'matching.commands', ?, 2, ?, 'event', '{}',
          'risk_submission', ?, 1000, ?)
        """, eventId, eventId.toString(), payload, eventId.toString(),
        Timestamp.from(Instant.ofEpochMilli(1000)))).isOne();
    assertThat(auditor.update("""
        INSERT INTO risk_service.cdc_delivery_observation
          (event_id, topic, partition_id, kafka_offset, observed_at_unix_ms)
        VALUES (?, 'matching.commands', 2, 14, 3000)
        """, eventId)).isOne();

    migrate(owner);
    final JdbcTemplate runtime = new JdbcTemplate(runtimeLogin(owner));
    assertThat(runtime.queryForObject("SELECT session_user", String.class))
        .isEqualTo("risk_service_runtime");
    assertThat(runtime.queryForObject("""
        SELECT octet_length(envelope_sha256) FROM risk_service.cdc_delivery_observation
        WHERE event_id = ?
        """, Integer.class, eventId)).isEqualTo(32);
    assertThat(runtime.queryForObject("""
        SELECT kafka_offset FROM risk_service.cdc_delivery_observation WHERE event_id = ?
        """, Long.class, eventId)).isEqualTo(14L);
    final var replay = new CdcDeliveryObservation(
        new CdcDeliveryEnvelope(eventId, eventId.toString(), payload, "event", "{}", 1000),
        new DeliveryPosition("matching.commands", 2, 19), 4000);
    final var store = new JdbcCdcDeliveryProgressStore(runtime);
    assertThat(store.observe(replay)).isEqualTo(CdcDeliveryObservationResult.ALREADY_RECORDED);
    assertThat(runtime.queryForObject("""
        SELECT kafka_offset FROM risk_service.cdc_delivery_observation WHERE event_id = ?
        """, Long.class, eventId)).isEqualTo(14L);
  }

  private void appendJournalAndOutbox(JdbcTemplate writer, UUID command, UUID event) {
    assertThat(writer.update("""
        INSERT INTO risk_service.admission_journal (
          command_id, order_id, account_id, symbol, venue_mic, side, quantity,
          order_type, tif, trading_day, sender_comp_id, target_comp_id, cl_ord_id,
          routing_partition, state, reason_code, reason_detail,
          created_at_unix_ms, updated_at_unix_ms,
          artifact_trading_day, artifact_content_sha256, routing_algorithm_version
        ) VALUES (?, gen_random_uuid(), gen_random_uuid(), '2330', 'XTAI', 'SIDE_BUY', 1,
          'CANCEL', 'CANCEL', DATE '2026-10-15', 'CLIENT', 'SERVER', ?,
          0, 'REJECTED', 'INVALID_COMMAND', 'Invalid command', 1, 1,
          DATE '2026-10-15', REPEAT('a', 64), 'v1')
        """, command, command.toString())).isOne();
    assertThat(writer.update("""
        INSERT INTO risk_service.outbox (
          event_id, topic, message_key, kafka_partition_id, payload, payload_type, headers_json,
          aggregate_type, aggregate_id, created_at_unix_ms, created_at
        ) VALUES (?, 'matching.commands', ?, 0, decode('010203', 'hex'), 'event', '{}',
          'risk_submission', ?, 1, TIMESTAMP '1970-01-01 00:00:00.001')
        """, event, command.toString(), command.toString())).isOne();
  }

  @DisplayName("local resilience markers reject blank values and negative timestamps")
  @Test
  void localResilienceMarkerConstraintsRejectInvalidValues() {
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(newDataSource());

    migrate(jdbcTemplate.getDataSource());

    assertThatThrownBy(
            () ->
                jdbcTemplate.update(
                    "INSERT INTO risk_service.local_resilience_marker "
                        + "(run_id, marker_value, created_at_unix_ms) VALUES (?, ?, ?)",
                    " ",
                    "marker",
                    1L))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertThatThrownBy(
            ()
                -> jdbcTemplate.update(
                    "INSERT INTO risk_service.local_resilience_marker "
                        + "(run_id, marker_value, created_at_unix_ms) VALUES (?, ?, ?)",
                    "run-1",
                    "marker",
                    -1L))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @DisplayName("risk outbox constraints reject a negative Kafka partition")
  @Test
  void constraintsRejectNegativeOutboxPartition() {
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(newDataSource());
    migrate(jdbcTemplate.getDataSource());

    assertThat(jdbcTemplate.update("""
        INSERT INTO risk_service.outbox (
          event_id, topic, message_key, kafka_partition_id, payload, payload_type, headers_json,
          aggregate_type, aggregate_id, created_at_unix_ms, created_at
        ) VALUES (gen_random_uuid(), 'matching.commands', 'order-1', 0, decode('01', 'hex'), 'event', '{}',
          'risk_submission', 'order-1', 1, TIMESTAMP '1970-01-01 00:00:00.001')
        """)).isOne();

    assertThatThrownBy(() -> jdbcTemplate.update(
            "UPDATE risk_service.outbox SET kafka_partition_id = -1"))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @DisplayName("rejected admission code must follow the ASCII machine token grammar")
  @ParameterizedTest
  @ValueSource(strings = {"", "invalid"})
  void rejectsInvalidRejectionCode(String code) {
    final JdbcTemplate jdbcTemplate = migratedRejection();

    assertThatThrownBy(() -> jdbcTemplate.update(
            "UPDATE risk_service.admission_journal SET reason_code = ?", code))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @DisplayName("rejected admission permits any uppercase ASCII token")
  @Test
  void acceptsMachineReadableRejectionCode() {
    final JdbcTemplate jdbcTemplate = migratedRejection();

    assertThat(jdbcTemplate.update(
        "UPDATE risk_service.admission_journal SET reason_code = ?", "LIMIT_2_EXCEEDED")).isOne();
  }

  @DisplayName("rejected admission detail must contain at least one character in SQL")
  @Test
  void rejectsEmptyRejectionDetail() {
    final JdbcTemplate jdbcTemplate = migratedRejection();

    assertThatThrownBy(() -> jdbcTemplate.update(
            "UPDATE risk_service.admission_journal SET reason_detail = ''"))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @DisplayName("SQL leaves nonempty detail whitespace validation to the application")
  @Test
  void acceptsNonemptyDetailWithoutUnicodeClassification() {
    final JdbcTemplate jdbcTemplate = migratedRejection();

    assertThat(jdbcTemplate.update(
        "UPDATE risk_service.admission_journal SET reason_detail = ?", " ")).isOne();
  }

  @DisplayName("reason columns remain nonnull independently of the state check")
  @ParameterizedTest
  @ValueSource(strings = {"reason_code", "reason_detail"})
  void rejectsNullReasonColumn(String column) {
    final JdbcTemplate jdbcTemplate = migratedRejection();

    assertThatThrownBy(() -> jdbcTemplate.update(
            "UPDATE risk_service.admission_journal SET " + column + " = NULL"))
        .isInstanceOf(DataIntegrityViolationException.class);
  }

  @DisplayName("pending and accepted admissions retain their existing reason semantics")
  @ParameterizedTest
  @ValueSource(strings = {"PENDING", "ACCEPTED"})
  void allowsNonrejectedAdmission(String state) {
    final JdbcTemplate jdbcTemplate = migratedRejection();

    assertThat(jdbcTemplate.update("""
        UPDATE risk_service.admission_journal SET state = ?,
          reason_code = 'not a machine code', reason_detail = ' '
        """, state)).isOne();
  }

  private JdbcTemplate migratedRejection() {
    final JdbcTemplate jdbcTemplate = new JdbcTemplate(newDataSource());
    migrate(jdbcTemplate.getDataSource());
    assertThat(jdbcTemplate.update("""
        INSERT INTO risk_service.admission_journal (
          command_id, order_id, account_id, symbol, venue_mic, side, quantity,
          order_type, tif, trading_day, sender_comp_id, target_comp_id, cl_ord_id,
          routing_partition, state, reason_code, reason_detail,
          created_at_unix_ms, updated_at_unix_ms,
          artifact_trading_day, artifact_content_sha256, routing_algorithm_version
        ) VALUES (
          '00000000-0000-0000-0000-000000000003', '00000000-0000-0000-0000-000000000001',
          '00000000-0000-0000-0000-000000000002', '2330', 'XTAI', 'SIDE_BUY', 1,
          'CANCEL', 'CANCEL', DATE '2026-10-15', 'CLIENT', 'SERVER', 'cancel-1',
          0, 'REJECTED', 'INVALID_COMMAND', 'Invalid command', 1, 1,
          DATE '2026-10-15', REPEAT('a', 64), 'v1')
        """)).isOne();
    return jdbcTemplate;
  }

  private DriverManagerDataSource newDataSource() {
    return PostgresTestDatabase.create("risk-service");
  }

  private DriverManagerDataSource runtimeLogin(DriverManagerDataSource migrationOwner) {
    final String password = UUID.randomUUID().toString();
    final JdbcTemplate owner = new JdbcTemplate(migrationOwner);
    final String provision = owner.queryForObject(
        "SELECT format('ALTER ROLE risk_service_runtime PASSWORD %L', ?)",
        String.class, password);
    owner.execute(provision);
    final DriverManagerDataSource runtime = new DriverManagerDataSource(
        migrationOwner.getUrl(), "risk_service_runtime", password);
    runtime.setSchema("risk_service");
    return runtime;
  }

  private void migrate(javax.sql.DataSource dataSource) {
    Flyway.configure()
        .dataSource(dataSource)
        .schemas("risk_service")
        .defaultSchema("risk_service")
        .locations("classpath:db/migration/risk-service")
        .load()
        .migrate();
  }

}
