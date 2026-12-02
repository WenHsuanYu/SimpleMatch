package com.simplematch.persistence.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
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
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Authenticates Persistence's current V1 schema and least-privilege runtime policy. */
class PersistenceRestrictedRuntimeIntegrationTest {
  @Test
  @Timeout(120)
  void runtimeWritesCurrentFactsButCannotRewriteImmutableFactsOrOwnSchemas() throws Exception {
    try (var fixture = new IsolatedDatabase();
        var administrator = fixture.administrator();
        var runtime = fixture.connect(Principal.PERSISTENCE_RUNTIME)) {
      assertThat(fixture.install(administrator, runtime)).isEqualTo(1);
      assertThat(fixture.install(administrator, runtime)).isZero();
      assertThat(Owner.PERSISTENCE.schema()).isEqualTo("persistence");

      try (var accountMigrator = fixture.connect(Principal.ACCOUNT_MIGRATOR);
          var statement = accountMigrator.createStatement()) {
        statement.execute("CREATE TABLE account_service.private_facts (id integer PRIMARY KEY)");
        statement.execute("INSERT INTO account_service.private_facts VALUES (1)");
      }

      try (var statement = runtime.createStatement()) {
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.matching_event_inbox VALUES "
                + "('persistence-matching-events', decode(repeat('ab', 32), 'hex'), "
                + "decode(repeat('cd', 32), 'hex'), 100)")).isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.trades VALUES "
                + "(decode(repeat('ef',32),'hex'), decode(repeat('ab',32),'hex'), "
                + "DATE '2026-12-01', 'session', 0, 1, 'XTAI', '2330', 10, 100)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.order_fills VALUES "
                + "(decode(repeat('ef',32),'hex'), 1, "
                + "'0198a001-0000-7000-8000-000000000001', "
                + "'0198a001-0000-7000-8000-000000000002', 1, 10, 100, 10, 0)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.matching_order_projections VALUES "
                + "('0198a001-0000-7000-8000-000000000001', "
                + "'0198a001-0000-7000-8000-000000000002', "
                + "'XTAI', '2330', 1, 'FILLED', 10, 0, decode(repeat('ab',32),'hex'))"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.matching_consumer_progress VALUES "
                + "('persistence-matching-events',0,42,100)")).isEqualTo(1);
        assertThat(statement.executeUpdate(
            "UPDATE persistence.matching_consumer_progress "
                + "SET last_processed_offset = 43 WHERE partition_id=0")).isEqualTo(1);
        assertThat(statement.executeUpdate(
            "INSERT INTO persistence.matching_consumer_quarantines "
                + "(consumer_name,topic,partition_id,offset_value,payload_sha256,"
                + "reason,status,quarantined_at_unix_ms) VALUES "
                + "('persistence-matching-events','matching.events',0,44,"
                + "decode(repeat('cd',32),'hex'),'gap','QUARANTINED',100)"))
            .isEqualTo(1);
        assertThat(statement.executeUpdate(
            "UPDATE persistence.matching_consumer_quarantines "
                + "SET status='RECOVERED',recovered_at_unix_ms=101 WHERE offset_value=44"))
            .isEqualTo(1);
        assertDenied(statement, "UPDATE persistence.trades SET price_units=200");
        assertDenied(statement, "DELETE FROM persistence.matching_event_inbox");
        assertDenied(statement, "TRUNCATE persistence.matching_event_inbox");
        assertDenied(statement, "CREATE TABLE persistence.unauthorized (id integer)");
        assertDenied(statement,
            "ALTER TABLE persistence.matching_consumer_progress ADD COLUMN unauthorized integer");
        assertDenied(statement, "SET ROLE persistence_migrator");
        assertDenied(statement, "SELECT * FROM persistence.flyway_schema_history");
        assertDenied(statement, "SELECT * FROM account_service.private_facts");
        assertDenied(statement, "INSERT INTO account_service.private_facts VALUES (2)");
      }

      try (var statement = administrator.createStatement();
          var result = statement.executeQuery(
              "SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication "
                  + "FROM pg_roles WHERE rolname = 'persistence_runtime'")) {
        assertThat(result.next()).isTrue();
        for (int column = 1; column <= 4; column++) {
          assertThat(result.getBoolean(column)).isFalse();
        }
      }
    }
  }

  private static void assertDenied(java.sql.Statement statement, String sql) {
    assertThatThrownBy(() -> statement.execute(sql))
        .isInstanceOf(SQLException.class)
        .extracting(error -> ((SQLException) error).getSQLState())
        .isEqualTo("42501");
  }

  private static PostgresMigration.Policy policy() {
    return new PostgresMigration.Policy(
        List.of(
            grant("matching_event_inbox", TablePrivilege.SELECT, TablePrivilege.INSERT),
            grant("trades", TablePrivilege.SELECT, TablePrivilege.INSERT),
            grant("order_fills", TablePrivilege.SELECT, TablePrivilege.INSERT),
            grant("matching_order_projections", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE),
            grant("matching_consumer_progress", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE),
            grant("matching_consumer_quarantines", TablePrivilege.SELECT, TablePrivilege.INSERT,
                TablePrivilege.UPDATE)),
        List.of(), List.of());
  }

  private static PostgresMigration.TableGrant grant(
      String name, TablePrivilege first, TablePrivilege... additional) {
    final Set<TablePrivilege> privileges = java.util.EnumSet.of(first, additional);
    return new PostgresMigration.TableGrant(name, privileges);
  }

  private static final class IsolatedDatabase implements AutoCloseable {
    private final UUID runId = UUID.randomUUID();
    private final String database = "simplematch_run_" + runId.toString().replace("-", "");
    private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.4")
        .withDatabaseName(database)
        .withLabel("simplematch.issue", "279")
        .withLabel("simplematch.run", runId.toString())
        .withCommand("postgres", "-c", "cluster_name=" + database)
        .withStartupTimeout(Duration.ofSeconds(90));
    private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
    private final String systemIdentifier;

    private IsolatedDatabase() throws Exception {
      try {
        postgres.start();
        for (Principal principal : Principal.values()) {
          passwords.put(principal, ("test-279-" + UUID.randomUUID()).toCharArray());
        }
        try (var admin = administrator();
            var statement = admin.createStatement();
            var result = statement.executeQuery(
                "SELECT system_identifier::text FROM pg_control_system()")) {
          assertThat(result.next()).isTrue();
          systemIdentifier = result.getString(1);
          PostgresBootstrap.provision(admin, ownership(),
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

    private RunOwnership ownership() {
      return new RunOwnership(runId, database, systemIdentifier);
    }

    private Connection administrator() throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(),
          postgres.getUsername(), postgres.getPassword());
    }

    private Connection connect(Principal principal) throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(), principal.role(),
          new String(passwords.get(principal)));
    }

    private int install(Connection admin, Connection runtime) throws SQLException {
      final var migrator = new DriverManagerDataSource();
      migrator.setDriverClassName("org.postgresql.Driver");
      migrator.setUrl(postgres.getJdbcUrl());
      migrator.setUsername(Principal.PERSISTENCE_MIGRATOR.role());
      migrator.setPassword(new String(passwords.get(Principal.PERSISTENCE_MIGRATOR)));
      return PostgresMigration.install(admin, ownership(), migrator, runtime,
          Owner.PERSISTENCE, "classpath:db/migration/persistence", policy());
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
