package com.simplematch.tools.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** PostgreSQL 18.4 public-interface contract for independent critical CDC provisioning. */
class PostgresPublicationsIntegrationTest {
  @Test
  void publicationReadinessRejectsCdcDdlOnPublicSchema() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var risk = fixture.login(Principal.RISK_CDC);
        var account = fixture.login(Principal.ACCOUNT_CDC)) {
      fixture.createOutboxes();
      PostgresPublications.provision(admin, fixture.ownership());
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT CREATE ON SCHEMA public TO risk_service_cdc");
      }
      assertThrows(IllegalStateException.class, () ->
          PostgresPublications.verifyConnectorReadiness(
              admin, fixture.ownership(), risk, account));
    }
  }

  @Test
  void publicationReadinessRejectsCdcSelectOutsideCriticalSchemas() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var risk = fixture.login(Principal.RISK_CDC);
        var account = fixture.login(Principal.ACCOUNT_CDC)) {
      fixture.createOutboxes();
      PostgresPublications.provision(admin, fixture.ownership());
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE TABLE public.unexpected_cdc_source (id bigint)");
        statement.execute("GRANT SELECT ON public.unexpected_cdc_source TO account_service_cdc");
      }
      assertThrows(IllegalStateException.class, () ->
          PostgresPublications.verifyConnectorReadiness(
              admin, fixture.ownership(), risk, account));
    }
  }

  @Test
  void publicationReadinessRejectsUnexpectedBootstrapSchemaUsage() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createOutboxes();
      PostgresPublications.provision(admin, fixture.ownership());
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT USAGE ON SCHEMA simplematch_bootstrap TO risk_service_cdc");
      }
      assertThrows(IllegalStateException.class,
          () -> PostgresPublications.verify(admin, fixture.ownership()));
    }
  }

  @Test
  void publicationReadinessRejectsSequencePrivilegesOutsideOutbox() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createOutboxes();
      PostgresPublications.provision(admin, fixture.ownership());
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE SEQUENCE public.unexpected_cdc_sequence");
        statement.execute("GRANT USAGE ON SEQUENCE public.unexpected_cdc_sequence "
            + "TO account_service_cdc");
      }
      assertThrows(IllegalStateException.class,
          () -> PostgresPublications.verify(admin, fixture.ownership()));
    }
  }

  @Test
  void provisionsOnlyNamedOutboxesWithRestrictedLoginsAndIdempotentRerun() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createOutboxes();
      PostgresPublications.provision(admin, fixture.ownership());
      PostgresPublications.verify(admin, fixture.ownership());
      assertEquals(2, count(admin, "SELECT count(*) FROM pg_publication"));
      assertEquals(2, count(admin, "SELECT count(*) FROM pg_publication_rel"));
      assertEquals(0, count(admin,
          "SELECT count(*) FROM pg_publication WHERE puballtables OR pubupdate OR "
              + "pubdelete OR pubtruncate OR NOT pubinsert"));
      assertEquals(0, count(admin, "SELECT count(*) FROM pg_publication_namespace"));
      for (var principal : new Principal[]{Principal.RISK_CDC, Principal.ACCOUNT_CDC}) {
        try (var cdc = fixture.login(principal);
            var query = cdc.createStatement();
            var rows = query.executeQuery("SELECT count(*) FROM " + principal.schema()
                + ".outbox")) {
          assertTrue(rows.next());
          assertEquals(0, rows.getInt(1));
        }
        try (var cdc = fixture.login(principal)) {
          denied(cdc, "INSERT INTO " + principal.schema() + ".outbox(id) VALUES (1)");
          denied(cdc, "UPDATE " + principal.schema() + ".outbox SET id=1");
          denied(cdc, "DELETE FROM " + principal.schema() + ".outbox");
          denied(cdc, "TRUNCATE " + principal.schema() + ".outbox");
          denied(cdc, "CREATE PUBLICATION unauthorized FOR TABLE "
              + principal.schema() + ".outbox");
          denied(cdc, "SELECT * FROM " + (principal == Principal.RISK_CDC
              ? "account_service" : "risk_service") + ".outbox");
        }
      }
      PostgresPublications.provision(admin, fixture.ownership());
      PostgresPublications.verify(admin, fixture.ownership());
      assertEquals(2, count(admin, "SELECT count(*) FROM pg_publication"));
    }
  }

  @Test
  void missingOutboxRollsBackBothPublicationsAndGrants() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createRiskOutbox();
      assertThrows(IllegalStateException.class,
          () -> PostgresPublications.provision(admin, fixture.ownership()));
      assertEquals(0, count(admin, "SELECT count(*) FROM pg_publication"));
      assertFalse(privileged(admin, Principal.RISK_CDC, "risk_service.outbox", "SELECT"));
    }
  }

  @Test
  void mismatchedOrBroadExistingPublicationIsRejectedWithoutRepair() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createOutboxes();
      try (var statement = admin.createStatement()) {
        statement.execute("CREATE PUBLICATION dbz_risk_service_outbox FOR ALL TABLES");
        statement.execute("CREATE PUBLICATION dbz_account_service_outbox "
            + "FOR TABLE account_service.outbox WITH (publish = 'insert')");
      }
      assertThrows(IllegalStateException.class,
          () -> PostgresPublications.provision(admin, fixture.ownership()));
      assertEquals(2, count(admin, "SELECT count(*) FROM pg_publication"));
      assertEquals(1, count(admin,
          "SELECT count(*) FROM pg_publication WHERE pubname='dbz_risk_service_outbox' "
              + "AND puballtables"));
      assertFalse(privileged(admin, Principal.ACCOUNT_CDC, "account_service.outbox", "SELECT"));
    }
  }

  @Test
  void verifiedProvisioningRejectsPermissionDriftAndMissingPublication() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createOutboxes();
      PostgresPublications.provision(admin, fixture.ownership());
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT SELECT ON account_service.outbox TO risk_service_cdc");
      }
      assertThrows(IllegalStateException.class,
          () -> PostgresPublications.verify(admin, fixture.ownership()));
      try (var statement = admin.createStatement()) {
        statement.execute("REVOKE SELECT ON account_service.outbox FROM risk_service_cdc");
        statement.execute("DROP PUBLICATION dbz_account_service_outbox");
      }
      assertThrows(IllegalStateException.class,
          () -> PostgresPublications.verify(admin, fixture.ownership()));
    }
  }

  @Test
  void existingLogicalSlotRemainsUnchangedDuringProvisioning() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createOutboxes();
      try (var statement = admin.createStatement()) {
        statement.execute("SELECT pg_create_logical_replication_slot('risk_service_outbox', "
            + "'pgoutput')");
      }
      final String original = scalar(admin, "SELECT confirmed_flush_lsn::text "
          + "FROM pg_replication_slots WHERE slot_name='risk_service_outbox'");
      PostgresPublications.provision(admin, fixture.ownership());
      assertEquals(original, scalar(admin, "SELECT confirmed_flush_lsn::text "
          + "FROM pg_replication_slots WHERE slot_name='risk_service_outbox'"));
      assertEquals(1, count(admin, "SELECT count(*) FROM pg_replication_slots"));
    }
  }

  @Test
  void failedSecondPublicationRollsBackTheFirstPublicationAndBothGrants() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createOutboxes();
      final Connection injecting = rejectSecondPublication(admin);
      final SQLException rejected = assertThrows(SQLException.class,
          () -> PostgresPublications.provision(injecting, fixture.ownership()));
      assertEquals("42501", rejected.getSQLState());
      assertEquals(0, count(admin, "SELECT count(*) FROM pg_publication"));
      assertFalse(privileged(admin, Principal.RISK_CDC, "risk_service.outbox", "SELECT"));
      assertFalse(privileged(admin, Principal.ACCOUNT_CDC, "account_service.outbox", "SELECT"));
    }
  }

  @Test
  void cdcColumnLevelDmlGrantCannotBypassTableRightsVerifier() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createOutboxes();
      PostgresPublications.provision(admin, fixture.ownership());
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT UPDATE(id) ON TABLE risk_service.outbox TO risk_service_cdc");
      }
      assertThrows(IllegalStateException.class,
          () -> PostgresPublications.verify(admin, fixture.ownership()));
    }
  }

  @Test
  void publicOutboxGrantsCannotBypassCdcReadiness() throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin()) {
      fixture.createOutboxes();
      PostgresPublications.provision(admin, fixture.ownership());
      try (var statement = admin.createStatement()) {
        statement.execute("GRANT UPDATE(id) ON TABLE risk_service.outbox TO PUBLIC");
        assertThrows(IllegalStateException.class,
            () -> PostgresPublications.verify(admin, fixture.ownership()));
        statement.execute("REVOKE UPDATE(id) ON TABLE risk_service.outbox FROM PUBLIC");

        statement.execute("GRANT MAINTAIN ON TABLE risk_service.outbox TO PUBLIC");
        assertThrows(IllegalStateException.class,
            () -> PostgresPublications.verify(admin, fixture.ownership()));
        statement.execute("REVOKE MAINTAIN ON TABLE risk_service.outbox FROM PUBLIC");

        statement.execute("GRANT SELECT ON TABLE risk_service.outbox TO PUBLIC");
        assertThrows(IllegalStateException.class,
            () -> PostgresPublications.verify(admin, fixture.ownership()));
      }
    }
  }

  @Test
  void authenticatedCdcReadinessRequiresPreprovisionedPublicationsAndCorrectSessionRoles()
      throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var riskCdc = fixture.login(Principal.RISK_CDC);
        var accountCdc = fixture.login(Principal.ACCOUNT_CDC)) {
      fixture.createOutboxes();
      assertThrows(IllegalStateException.class, () ->
          PostgresPublications.verifyConnectorReadiness(
              admin, fixture.ownership(), riskCdc, accountCdc),
          "No connector registration should proceed before publication provisioning");

      PostgresPublications.provision(admin, fixture.ownership());
      PostgresPublications.verifyConnectorReadiness(
          admin, fixture.ownership(), riskCdc, accountCdc);
      assertThrows(IllegalStateException.class, () ->
          PostgresPublications.verifyConnectorReadiness(
              admin, fixture.ownership(), accountCdc, riskCdc),
          "Swapping the Risk and Account replication logins must fail closed");
      assertThrows(IllegalStateException.class, () ->
          PostgresPublications.verifyConnectorReadiness(
              admin, fixture.ownership(), admin, accountCdc),
          "A bootstrap administrator must never authenticate as a connector");
    }
  }

  @Test
  void authenticatedCdcReadinessRejectsRevokedSourceSelectWithoutAutoRepair()
      throws Exception {
    try (var fixture = new Fixture(); var admin = fixture.admin();
        var riskCdc = fixture.login(Principal.RISK_CDC);
        var accountCdc = fixture.login(Principal.ACCOUNT_CDC)) {
      fixture.createOutboxes();
      PostgresPublications.provision(admin, fixture.ownership());
      try (var statement = admin.createStatement()) {
        statement.execute("REVOKE SELECT ON TABLE risk_service.outbox FROM risk_service_cdc");
      }
      assertThrows(IllegalStateException.class, () ->
          PostgresPublications.verifyConnectorReadiness(
              admin, fixture.ownership(), riskCdc, accountCdc),
          "Revoked Outbox access must reject startup instead of repairing grants");
      assertFalse(privileged(admin, Principal.RISK_CDC, "risk_service.outbox", "SELECT"));
    }
  }

  private static Connection rejectSecondPublication(Connection delegate) {
    return (Connection) Proxy.newProxyInstance(
        PostgresPublicationsIntegrationTest.class.getClassLoader(),
        new Class<?>[]{Connection.class}, (_, method, args) -> {
          if ("createStatement".equals(method.getName())) {
            final Statement statement = (Statement) invoke(delegate, method, args);
            return Proxy.newProxyInstance(
                PostgresPublicationsIntegrationTest.class.getClassLoader(),
                new Class<?>[]{Statement.class}, (_, sqlMethod, sqlArgs) -> {
                  if ("execute".equals(sqlMethod.getName())
                      && sqlArgs[0] instanceof String sql
                      && sql.startsWith("CREATE PUBLICATION \"dbz_account_service_outbox\"")) {
                    throw new SQLException("Injected second publication failure", "42501");
                  }
                  return invoke(statement, sqlMethod, sqlArgs);
                });
          }
          return invoke(delegate, method, args);
        });
  }

  private static Object invoke(Object delegate, Method method, Object[] args) throws Throwable {
    try {
      return method.invoke(delegate, args);
    } catch (InvocationTargetException exception) {
      throw exception.getCause();
    }
  }

  private static void denied(Connection connection, String sql) throws SQLException {
    try (var statement = connection.createStatement()) {
      assertEquals("42501",
          assertThrows(SQLException.class, () -> statement.execute(sql)).getSQLState(), sql);
    }
  }

  private static boolean privileged(Connection admin, Principal role, String relation,
      String privilege) throws SQLException {
    try (var query = admin.prepareStatement("SELECT has_table_privilege(?, ?, ?)")) {
      query.setString(1, role.role());
      query.setString(2, relation);
      query.setString(3, privilege);
      try (var rows = query.executeQuery()) {
        assertTrue(rows.next());
        return rows.getBoolean(1);
      }
    }
  }

  private static long count(Connection connection, String sql) throws SQLException {
    try (var statement = connection.createStatement(); var rows = statement.executeQuery(sql)) {
      assertTrue(rows.next());
      return rows.getLong(1);
    }
  }

  private static String scalar(Connection connection, String sql) throws SQLException {
    try (var statement = connection.createStatement(); var rows = statement.executeQuery(sql)) {
      assertTrue(rows.next());
      return rows.getString(1);
    }
  }

  private static final class Fixture implements AutoCloseable {
    private final UUID id = UUID.randomUUID();
    private final String database = "simplematch_run_" + id.toString().replace("-", "");
    private final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.4")
        .withDatabaseName(database)
        .withLabel("simplematch.issue", "276")
        .withLabel("simplematch.run", id.toString())
        .withCommand("postgres", "-c", "cluster_name=" + database, "-c", "wal_level=logical")
        .withStartupTimeout(Duration.ofSeconds(90));
    private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);
    private final String systemIdentifier;

    private Fixture() throws Exception {
      try {
        postgres.start();
        for (var principal : Principal.values()) {
          passwords.put(principal, ("test-only-" + UUID.randomUUID()).toCharArray());
        }
        try (var admin = admin()) {
          systemIdentifier = scalar(admin,
              "SELECT system_identifier::text FROM pg_control_system()");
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
      return new RunOwnership(id, database, systemIdentifier);
    }

    private Connection admin() throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(),
          postgres.getPassword());
    }

    private Connection login(Principal principal) throws SQLException {
      return DriverManager.getConnection(postgres.getJdbcUrl(), principal.role(),
          new String(passwords.get(principal)));
    }

    private void createRiskOutbox() throws SQLException {
      try (var migrator = login(Principal.RISK_MIGRATOR);
          var statement = migrator.createStatement()) {
        statement.execute("CREATE TABLE risk_service.outbox (id bigint PRIMARY KEY)");
      }
    }

    private void createOutboxes() throws SQLException {
      createRiskOutbox();
      try (var migrator = login(Principal.ACCOUNT_MIGRATOR);
          var statement = migrator.createStatement()) {
        statement.execute("CREATE TABLE account_service.outbox (id bigint PRIMARY KEY)");
      }
    }

    @Override
    public void close() {
      try {
        postgres.close();
      } finally {
        passwords.values().forEach(chars -> Arrays.fill(chars, '\0'));
      }
    }
  }
}
