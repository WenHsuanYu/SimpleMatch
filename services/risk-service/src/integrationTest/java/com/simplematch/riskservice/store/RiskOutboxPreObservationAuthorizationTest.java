package com.simplematch.riskservice.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.riskservice.admission.AdmissionLifecycleTransactions;
import com.simplematch.riskservice.admission.AdmissionOutboxFactory;
import com.simplematch.riskservice.admission.AdmissionOutboxPublisher;
import com.simplematch.riskservice.admission.AdmissionState;
import com.simplematch.riskservice.admission.ReservationOutcome;
import com.simplematch.riskservice.outbox.OutboxRecord;
import com.simplematch.tools.postgresql.NativePostgresFixture;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.postgresql.PostgresPrincipals.RunOwnership;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Verifies pre-observation Outbox authority through an authenticated Risk runtime login. */
class RiskOutboxPreObservationAuthorizationTest {
  @Test
  @DisplayName("restricted Risk runtime commits Outbox but cannot mutate it before CDC observation")
  void runtimeCanCommitButCannotRewriteUnobservedOutbox() throws Exception {
    try (var fixture = new RiskDatabase();
        var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      final var flyway = fixture.flyway();
      flyway.migrate();

      final DataSource runtimeSource = fixture.source(Principal.RISK_RUNTIME);
      final JdbcTemplate writer = new JdbcTemplate(runtimeSource);
      final JdbcTemplate auditor = new JdbcTemplate(fixture.source(Principal.RISK_MIGRATOR));
      final TransactionTemplate transaction =
          new TransactionTemplate(new DataSourceTransactionManager(runtimeSource));
      final UUID eventId = UUID.randomUUID();
      final UUID commandId = UUID.randomUUID();
      final OutboxRecord record = outboxRecord(eventId);
      transaction.executeWithoutResult(ignored -> {
        appendJournal(writer, commandId);
        new JdbcOutboxRepository(writer).insert(record);
      });
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM risk_service.admission_journal WHERE command_id = ?",
          Integer.class, commandId)).isOne();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM risk_service.cdc_delivery_observation WHERE command_id = ?",
          Integer.class, eventId)).isZero();

      final String sourceFingerprint =
          auditor.queryForObject(
              """
              SELECT encode(risk_service.cdc_outbox_envelope_sha256(o), 'hex')
              FROM risk_service.outbox o WHERE command_id = ?
              """,
              String.class,
              eventId);
      assertDenied(runtime, "UPDATE risk_service.outbox SET payload = decode('ff', 'hex') "
          + "WHERE command_id = ?", eventId);
      assertDenied(runtime, "DELETE FROM risk_service.outbox WHERE command_id = ?", eventId);
      assertDenied(runtime, "TRUNCATE risk_service.outbox CASCADE", null);
      assertDenied(
          runtime, "ALTER TABLE risk_service.outbox ADD COLUMN unauthorized integer", null);
      assertDenied(runtime, "SET ROLE risk_service_migrator", null);

      assertThat(
              auditor.queryForObject(
                  """
                  SELECT encode(risk_service.cdc_outbox_envelope_sha256(o), 'hex')
                  FROM risk_service.outbox o WHERE command_id = ?
                  """,
                  String.class,
                  eventId))
          .isEqualTo(sourceFingerprint);
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM risk_service.cdc_delivery_observation WHERE command_id = ?",
          Integer.class, eventId)).isZero();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM risk_service.outbox WHERE command_id = ?",
          Integer.class, eventId)).isOne();

      final UUID rolledBackEvent = UUID.randomUUID();
      final UUID rolledBackCommand = UUID.randomUUID();
      transaction.executeWithoutResult(status -> {
        appendJournal(writer, rolledBackCommand);
        new JdbcOutboxRepository(writer).insert(outboxRecord(rolledBackEvent));
        assertThat(writer.queryForObject(
            "SELECT count(*) FROM risk_service.admission_journal WHERE command_id = ?",
            Integer.class, rolledBackCommand)).isOne();
        assertThat(writer.queryForObject(
            "SELECT count(*) FROM risk_service.outbox WHERE command_id = ?",
            Integer.class, rolledBackEvent)).isOne();
        assertThatThrownBy(() -> writer.update(
            "UPDATE risk_service.outbox SET payload = decode('ff', 'hex') WHERE command_id = ?",
            rolledBackEvent)).rootCause().isInstanceOfSatisfying(SQLException.class,
                failure -> assertThat(failure.getSQLState()).isEqualTo("42501"));
        status.setRollbackOnly();
      });
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM risk_service.outbox WHERE command_id = ?",
          Integer.class, rolledBackEvent)).isZero();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM risk_service.admission_journal WHERE command_id = ?",
          Integer.class, rolledBackCommand)).isZero();
    }
  }

  @Test
  @DisplayName("restricted Risk runtime finalizes the real journal and Outbox transaction")
  void restrictedRuntimeCanFinalizeThroughProductionRepositories() throws Exception {
    try (var fixture = new RiskDatabase();
        var runtime = fixture.login(Principal.RISK_RUNTIME)) {
      fixture.flyway().migrate();
      final DataSource runtimeSource = fixture.source(Principal.RISK_RUNTIME);
      final var writer = new JdbcTemplate(runtimeSource);
      final var auditor = new JdbcTemplate(fixture.source(Principal.RISK_MIGRATOR));
      final UUID commandId = UUID.randomUUID();
      appendJournal(writer, commandId);
      final Clock clock = Clock.fixed(Instant.ofEpochMilli(1_000), ZoneOffset.UTC);
      final var lifecycle =
          AdmissionLifecycleTransactions.builder(
                  new JdbcAdmissionJournalRepository(writer),
                  new AdmissionOutboxPublisher(
                      new JdbcOutboxRepository(writer),
                      new AdmissionOutboxFactory("matching.commands", clock)),
                  (command, at) -> {
                    throw new AssertionError("finalization must reuse the persisted route");
                  },
                  new TransactionTemplate(new DataSourceTransactionManager(runtimeSource)))
              .clock(clock)
              .sessionGate(
                  new AdmissionLifecycleTransactions.SessionAdmissionGate() {
                    @Override
                    public void acquireSharedLock() {}

                    @Override
                    public boolean isSessionClosed() {
                      return false;
                    }
                  })
              .build();

      final var accepted = lifecycle.finalizeAdmission(
          commandId, ReservationOutcome.ACCEPTED);
      assertThat(accepted.state()).isEqualTo(AdmissionState.ACCEPTED);
      assertThat(auditor.queryForObject(
          "SELECT state FROM risk_service.admission_journal WHERE command_id = ?",
          String.class, commandId)).isEqualTo("ACCEPTED");
      assertThat(auditor.queryForObject(
          "SELECT version FROM risk_service.admission_journal WHERE command_id = ?",
          Long.class, commandId)).isOne();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM risk_service.outbox WHERE message_key = ?",
          Integer.class, commandId.toString())).isOne();
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM risk_service.cdc_delivery_observation",
          Integer.class)).isZero();
      assertThat(lifecycle.finalizeAdmission(
          commandId, ReservationOutcome.ACCEPTED)).isEqualTo(accepted);
      assertThat(auditor.queryForObject(
          "SELECT count(*) FROM risk_service.outbox", Integer.class)).isOne();
      assertDenied(runtime, "UPDATE risk_service.outbox SET payload = decode('ff', 'hex')", null);
    }
  }

  private static void assertDenied(Connection runtime, String query, UUID eventId) {
    final var ds = new SingleConnectionDataSource(runtime, true);
    assertThatThrownBy(() -> {
      if (eventId != null) {
        JdbcClient.create(ds).sql(query).param(eventId).update();
      } else {
        new JdbcTemplate(ds).execute(query);
      }
    })
        .isInstanceOf(DataAccessException.class)
        .rootCause()
        .isInstanceOf(SQLException.class)
        .satisfies(error ->
            assertThat(((SQLException) error).getSQLState()).isEqualTo("42501"));
  }

  private static OutboxRecord outboxRecord(UUID eventId) {
    return OutboxRecord.create(
        new OutboxRecord.EventInfo(eventId.toString(), 123L),
        OutboxRecord.Routing.withPartition("matching.commands", eventId.toString(), 0),
        new OutboxRecord.PayloadEnvelope(new byte[] {1, 2, 3}, "event", "{}"),
        new OutboxRecord.AggregateRef("order_admission", eventId.toString()));
  }

  private static void appendJournal(JdbcTemplate writer, UUID commandId) {
    writer.update(
        """
        INSERT INTO risk_service.admission_journal (
          command_id, order_id, account_id, symbol, venue_mic, side, quantity,
          limit_price_units, order_type, tif, trading_day, sender_comp_id, target_comp_id,
          cl_ord_id, routing_snapshot_id, routing_partition, state, version,
          created_at_unix_ms, updated_at_unix_ms, artifact_trading_day,
          artifact_content_sha256, routing_algorithm_version
        ) VALUES (?, ?, ?, '2330', 'XTAI', 'SIDE_BUY', 1, 100, 'ORDER_TYPE_LIMIT',
          'TIME_IN_FORCE_ROD', DATE '2026-12-01', 'S', 'T', ?, ?, 0, 'PENDING', 0,
          123, 123, DATE '2026-12-01', repeat('a', 64), 'v1')
        """,
        commandId,
        commandId,
        UUID.randomUUID(),
        commandId.toString(),
        UUID.randomUUID());
  }

  private static final class RiskDatabase implements AutoCloseable {
    private final UUID runId = UUID.randomUUID();
    private final String database = "simplematch_run_" + runId.toString().replace("-", "");
    private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.4")
        .withDatabaseName(database)
        .withLabel("simplematch.issue", "271")
        .withLabel("simplematch.run", runId.toString())
        .withCommand("postgres", "-c", "cluster_name=" + database)
        .withStartupTimeout(Duration.ofSeconds(90));
    private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
    private final String systemIdentifier;

    private RiskDatabase() throws Exception {
      try {
        for (var principal : Principal.values()) {
          passwords.put(principal, ("test-271-" + UUID.randomUUID()).toCharArray());
        }
        NativePostgresFixture.prepare(postgres, passwords);
        postgres.start();
        try (var admin = admin()) {
          systemIdentifier =
              JdbcClient.create(new SingleConnectionDataSource(admin, true))
                  .sql("SELECT system_identifier::text FROM pg_control_system()")
                  .query(String.class)
                  .single();
          NativePostgresFixture.run(postgres, ownership(), "bootstrap.sql");
        }
      } catch (Exception | Error failure) {
        try {
          close();
        } catch (RuntimeException cleanupFailure) {
          failure.addSuppressed(cleanupFailure);
        }
        throw failure;
      }
    }

    private RunOwnership ownership() {
      return new RunOwnership(runId, database, systemIdentifier);
    }

    private Connection admin() throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(),
          postgres.getUsername(), postgres.getPassword());
    }

    private Connection login(Principal principal) throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(),
          principal.role(), new String(passwords.get(principal)));
    }

    private DataSource source(Principal principal) {
      final var result = new DriverManagerDataSource(postgres.getJdbcUrl(),
          principal.role(), new String(passwords.get(principal)));
      result.setSchema("risk_service");
      return result;
    }

    private Flyway flyway() {
      return Flyway.configure().dataSource(source(Principal.RISK_MIGRATOR))
          .schemas("risk_service").createSchemas(false)
          .locations("classpath:db/migration/risk-service")
          .load();
    }

    @Override
    public void close() {
      try {
        postgres.close();
      } finally {
        passwords.values().forEach(password -> Arrays.fill(password, '\0'));
      }
    }
  }
}
