package com.simplematch.quickfixgateway.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration;
import com.simplematch.tools.postgresql.PostgresMigration.SequenceGrant;
import com.simplematch.tools.postgresql.PostgresMigration.SequencePrivilege;
import com.simplematch.tools.postgresql.PostgresMigration.TableGrant;
import com.simplematch.tools.postgresql.PostgresMigration.TablePrivilege;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Verifies the real QuickFIX V1 through the restricted #274/#275 PostgreSQL installer. */
class QuickFixGatewayRestrictedMigrationIntegrationTest {
  @Test
  void freshV1InstallsWithoutDatabaseCreateAndRuntimeCannotEscalate() throws Exception {
    try (var fixture = new GatewayDatabase();
        var admin = fixture.loginAdmin();
        var runtime = fixture.login(Principal.QUICKFIX_RUNTIME)) {
      try (var migrator = fixture.login(Principal.QUICKFIX_MIGRATOR)) {
        assertThat(scalar(migrator, "SELECT current_user"))
            .isEqualTo(Principal.QUICKFIX_MIGRATOR.role());
        assertThat(booleanScalar(migrator,
            "SELECT has_database_privilege(current_database(), 'CREATE')"))
            .isFalse();
      }

      final var policy = currentRuntimePolicy();
      final var migratorSource = fixture.migratorDataSource();
      assertEquals(1, PostgresMigration.install(admin, fixture.ownership(),
          migratorSource, runtime, PostgresMigration.Owner.QUICKFIX,
          "classpath:db/migration/quickfix-gateway", policy));
      assertEquals(0, PostgresMigration.install(admin, fixture.ownership(),
          migratorSource, runtime, PostgresMigration.Owner.QUICKFIX,
          "classpath:db/migration/quickfix-gateway", policy));

      try (var migrator = fixture.login(Principal.QUICKFIX_MIGRATOR)) {
        assertThat(scalar(migrator,
            "SELECT COUNT(*) FROM quickfix_gateway.flyway_schema_history "
                + "WHERE version = '1' AND success"))
            .isEqualTo("1");
        assertThat(scalar(migrator,
            "SELECT COUNT(*) FROM information_schema.tables "
                + "WHERE table_schema='quickfix_gateway' AND table_type='BASE TABLE'"))
            .isEqualTo("10");
      }

      assertThat(scalar(runtime, "SELECT current_user"))
          .isEqualTo(Principal.QUICKFIX_RUNTIME.role());
      assertCurrentBusinessDml(runtime);
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE TABLE account_service.private_fixture (id INTEGER PRIMARY KEY)");
      }
      assertDenied(runtime, "CREATE TABLE quickfix_gateway.unauthorized (id integer)");
      assertDenied(runtime, "CREATE TABLE public.unauthorized (id integer)");
      assertDenied(runtime, "SET ROLE quickfix_gateway_migrator");
      assertDenied(runtime, "SELECT * FROM quickfix_gateway.flyway_schema_history");
      assertDenied(runtime, "SELECT * FROM account_service.private_fixture");
      assertDenied(runtime, "UPDATE quickfix_gateway.matching_event_inbox "
          + "SET received_at_unix_ms = 20");
      assertDenied(runtime, "DELETE FROM quickfix_gateway.fix_delivery_intents");
    }
  }

  private static PostgresMigration.Policy currentRuntimePolicy() {
    return new PostgresMigration.Policy(
        List.of(
            table("matching_event_inbox", TablePrivilege.SELECT, TablePrivilege.INSERT),
            table("fix_delivery_intents", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE),
            table("matching_consumer_progress", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE),
            table("matching_consumer_quarantines", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE),
            table("gateway_operation_audit", TablePrivilege.INSERT),
            table("sessions", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE, TablePrivilege.DELETE),
            table("messages", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.DELETE),
            table("event_log", TablePrivilege.INSERT),
            table("messages_log", TablePrivilege.INSERT)),
        List.of(
            new SequenceGrant("event_log_sequence", Set.of(SequencePrivilege.USAGE)),
            new SequenceGrant("messages_log_sequence", Set.of(SequencePrivilege.USAGE))),
        List.of());
  }

  private static TableGrant table(String name, TablePrivilege... privileges) {
    return new TableGrant(name, Set.copyOf(Arrays.asList(privileges)));
  }

  private static void assertCurrentBusinessDml(Connection runtime) throws SQLException {
    try (var sql = runtime.createStatement()) {
      assertEquals(1, sql.executeUpdate("""
          INSERT INTO quickfix_gateway.matching_event_inbox
            (consumer_name, event_id, payload_sha256, raw_payload, received_at_unix_ms)
          VALUES ('quickfix-final-matching-events', decode(repeat('01',32),'hex'),
            decode(repeat('02',32),'hex'), decode('03','hex'), 10)
          """));
      assertThat(scalar(runtime, "SELECT COUNT(*) FROM quickfix_gateway.matching_event_inbox"))
          .isEqualTo("1");
      assertEquals(1, sql.executeUpdate("""
          INSERT INTO quickfix_gateway.fix_delivery_intents (
            delivery_id, event_id, recipient_order_id, delivery_index, source_partition,
            source_offset, session_id, order_id, client_order_id, symbol, side, order_quantity,
            exec_id, exec_type, ord_status, last_quantity, last_price_units, cumulative_quantity,
            leaves_quantity, average_price_units, text, status, created_at_unix_ms
          ) VALUES (decode(repeat('04',32),'hex'), decode(repeat('01',32),'hex'),
            gen_random_uuid(), 0, 0, 1, 'FIX.4.4:SIMPLEMATCH->CLIENT', 'O-C1', 'C1',
            '2330', 1, 100, 'E1', '0', '0', 0, 0, 0, 100, 0, '', 'PENDING', 10)
          """));
      assertEquals(1, sql.executeUpdate(
          "UPDATE quickfix_gateway.fix_delivery_intents "
              + "SET status='SENT', sent_at_unix_ms=11 WHERE status='PENDING'"));
      assertEquals(1, sql.executeUpdate("""
          INSERT INTO quickfix_gateway.matching_consumer_progress
            (consumer_name, partition_id, last_processed_offset, updated_at_unix_ms)
          VALUES ('quickfix-final-matching-events', 0, 1, 11)
          """));
      assertEquals(1, sql.executeUpdate(
          "UPDATE quickfix_gateway.matching_consumer_progress "
              + "SET last_processed_offset=2 WHERE partition_id=0"));
      assertEquals(1, sql.executeUpdate("""
          INSERT INTO quickfix_gateway.matching_consumer_quarantines
            (consumer_name, topic, partition_id, offset_value, payload_sha256, reason,
              status, quarantined_at_unix_ms)
          VALUES ('quickfix', 'matching.events', 0, 2, decode(repeat('02',32),'hex'),
            'invalid event', 'QUARANTINED', 11)
          """));
      assertEquals(1, sql.executeUpdate("""
          UPDATE quickfix_gateway.matching_consumer_quarantines
          SET status='RECOVERED', recovered_at_unix_ms=12
          WHERE partition_id=0 AND offset_value=2
          """));
      assertEquals(1, sql.executeUpdate("""
          INSERT INTO quickfix_gateway.gateway_operation_audit
            (audit_id, operation, actor, reason, outcome, gate_state, readiness,
              recorded_at_unix_ms)
          VALUES (gen_random_uuid(), 'OPEN', 'operator', 'ready',
            'ACCEPTED', 'OPEN', 'OPEN_ELIGIBLE', 12)
          """));
      assertEquals(1, sql.executeUpdate("""
          INSERT INTO quickfix_gateway.sessions
            (beginstring, sendercompid, sendersubid, senderlocid, targetcompid,
              targetsubid, targetlocid, session_qualifier, creation_time,
              incoming_seqnum, outgoing_seqnum)
          VALUES ('FIX.4.4', 'SIMPLEMATCH', '', '', 'CLIENT', '', '', '',
            CURRENT_TIMESTAMP, 1, 1)
          """));
      assertEquals(1, sql.executeUpdate("""
          INSERT INTO quickfix_gateway.messages
            (beginstring, sendercompid, sendersubid, senderlocid, targetcompid,
              targetsubid, targetlocid, session_qualifier, msgseqnum, message)
          VALUES ('FIX.4.4', 'SIMPLEMATCH', '', '', 'CLIENT', '', '', '', 1, 'message')
          """));
      for (String table : List.of("event_log", "messages_log")) {
        assertEquals(1, sql.executeUpdate("INSERT INTO quickfix_gateway." + table + """
            (time, beginstring, sendercompid, sendersubid, senderlocid, targetcompid,
              targetsubid, targetlocid, session_qualifier, text)
            VALUES (CURRENT_TIMESTAMP, 'FIX.4.4', 'SIMPLEMATCH', '', '', 'CLIENT',
              '', '', '', 'persisted')
            """));
      }
    }
  }

  private static String scalar(Connection connection, String query) throws SQLException {
    try (var sql = connection.createStatement(); var rows = sql.executeQuery(query)) {
      assertThat(rows.next()).isTrue();
      return rows.getString(1);
    }
  }

  private static boolean booleanScalar(Connection connection, String query) throws SQLException {
    try (var sql = connection.createStatement(); var rows = sql.executeQuery(query)) {
      assertThat(rows.next()).isTrue();
      return rows.getBoolean(1);
    }
  }

  private static void assertDenied(Connection runtime, String query) throws SQLException {
    try (var sql = runtime.createStatement()) {
      assertThat(assertThrows(SQLException.class, () -> sql.execute(query)).getSQLState())
          .isEqualTo("42501");
    }
  }

  private static final class GatewayDatabase implements AutoCloseable {
    private final UUID runId = UUID.randomUUID();
    private final String databaseName = "simplematch_run_" + runId.toString().replace("-", "");
    private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.4")
        .withDatabaseName(databaseName)
        .withCommand("postgres", "-c", "cluster_name=" + databaseName)
        .withLabel("simplematch.issue", "281")
        .withLabel("simplematch.run", runId.toString())
        .withStartupTimeout(Duration.ofSeconds(90));
    private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
    private final RunOwnership ownership;

    GatewayDatabase() throws Exception {
      try {
        postgres.start();
        for (var principal : Principal.values()) {
          passwords.put(principal, UUID.randomUUID().toString().toCharArray());
        }
        try (var admin = loginAdmin()) {
          ownership = new RunOwnership(runId, databaseName,
              scalar(admin, "SELECT system_identifier::text FROM pg_control_system()"));
          PostgresBootstrap.provision(admin, ownership,
              principal -> passwords.get(principal).clone());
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

    RunOwnership ownership() {
      return ownership;
    }

    Connection loginAdmin() throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(),
          postgres.getUsername(), postgres.getPassword());
    }

    Connection login(Principal principal) throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(), principal.role(),
          new String(passwords.get(principal)));
    }

    DriverManagerDataSource migratorDataSource() {
      return new DriverManagerDataSource(postgres.getJdbcUrl(),
          Principal.QUICKFIX_MIGRATOR.role(),
          new String(passwords.get(Principal.QUICKFIX_MIGRATOR)));
    }

    @Override
    public void close() {
      for (char[] password : passwords.values()) {
        Arrays.fill(password, '\0');
      }
      postgres.close();
    }
  }
}
