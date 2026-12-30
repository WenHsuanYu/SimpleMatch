package com.simplematch.tools.dependencies;

import com.simplematch.tools.postgresql.NativePostgresFixture;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.postgresql.PostgresPrincipals.RunOwnership;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Run-owned PostgreSQL bootstrap, owner Flyway, and authenticated critical CDC startup gate. */
final class CriticalCdcProvisioner implements AutoCloseable {
  enum Drift {
    NONE, MISSING_PUBLICATION, BROAD_PUBLICATION, REVOKED_SELECT,
    CROSS_TABLE_READ, COLUMN_WRITE, DATABASE_CREATE, DEFAULT_FUNCTION_GRANT,
    MISSING_SCRAM, WRONG_PUBLICATION_OWNER, FUNCTION_EXECUTE
  }

  private final Drift drift;
  private final EnumMap<Principal, char[]> passwords = new EnumMap<>(Principal.class);

  CriticalCdcProvisioner() {
    this(Drift.NONE);
  }

  CriticalCdcProvisioner(Drift drift) {
    this.drift = drift;
    for (Principal principal : Principal.values()) {
      passwords.put(principal, ("isolated-cdc-test-" + UUID.randomUUID()).toCharArray());
    }
  }

  void prepare(PostgreSQLContainer postgres) {
    NativePostgresFixture.prepare(postgres, passwords);
  }

  void install(PostgreSQLContainer postgres, String runId) throws Exception {
    final UUID identifier = UUID.fromString(runId);
    try (var admin = connection(postgres, postgres.getUsername(), postgres.getPassword())) {
      final String systemIdentifier =
          JdbcClient.create(new SingleConnectionDataSource(admin, true))
              .sql("SELECT system_identifier::text FROM pg_control_system()")
              .query(String.class)
              .single();
      final var ownership =
          new RunOwnership(identifier, postgres.getDatabaseName(), systemIdentifier);
      NativePostgresFixture.run(postgres, ownership, "bootstrap.sql");
      final var riskFlyway = Flyway.configure()
          .dataSource(source(postgres, Principal.RISK_MIGRATOR))
          .schemas("risk_service").createSchemas(false)
          .locations("classpath:db/migration/risk-service")
          .load();
      riskFlyway.migrate();
      riskFlyway.validate();
      final var accountFlyway = Flyway.configure()
          .dataSource(source(postgres, Principal.ACCOUNT_MIGRATOR))
          .schemas("account_service").createSchemas(false)
          .locations("classpath:db/migration/account-service")
          .load();
      accountFlyway.migrate();
      accountFlyway.validate();
      NativePostgresFixture.run(postgres, ownership, "publications.sql");
      introduceDrift(admin);
      NativePostgresFixture.run(postgres, ownership, "publication-readiness.sql");
      NativePostgresFixture.verifyCdcLogin(postgres, ownership, Principal.RISK_CDC);
      NativePostgresFixture.verifyCdcLogin(postgres, ownership, Principal.ACCOUNT_CDC);
    }
  }

  private void introduceDrift(Connection admin) throws SQLException {
    if (drift == Drift.NONE) {
      return;
    }
    final String catalog = admin.getCatalog().replace("\"", "\"\"");
    final String sql = switch (drift) {
      case MISSING_PUBLICATION -> "DROP PUBLICATION dbz_risk_service_outbox";
      case BROAD_PUBLICATION -> "ALTER PUBLICATION dbz_risk_service_outbox "
          + "SET (publish = 'insert,update')";
      case REVOKED_SELECT -> "REVOKE SELECT ON risk_service.outbox FROM risk_service_cdc";
      case CROSS_TABLE_READ ->
          "GRANT SELECT ON risk_service.admission_journal TO risk_service_cdc";
      case COLUMN_WRITE -> "GRANT UPDATE(payload) ON risk_service.outbox TO risk_service_cdc";
      case DATABASE_CREATE ->
          "GRANT CREATE ON DATABASE \"" + catalog + "\" TO risk_service_runtime";
      case DEFAULT_FUNCTION_GRANT -> "ALTER DEFAULT PRIVILEGES FOR ROLE risk_service_migrator "
          + "GRANT EXECUTE ON FUNCTIONS TO PUBLIC";
      case MISSING_SCRAM -> "ALTER ROLE risk_service_runtime PASSWORD NULL";
      case WRONG_PUBLICATION_OWNER ->
          "ALTER PUBLICATION dbz_risk_service_outbox OWNER TO risk_service_migrator";
      case FUNCTION_EXECUTE -> "GRANT EXECUTE ON FUNCTION "
          + "risk_service.cdc_outbox_envelope_sha256(risk_service.outbox) TO risk_service_cdc";
      case NONE -> throw new IllegalStateException("Expected a CDC authorization drift");
    };
    new JdbcTemplate(new SingleConnectionDataSource(admin, true)).execute(sql);
  }

  String login(CdcOwner owner) {
    return cdcPrincipal(owner).role();
  }

  String password(CdcOwner owner) {
    return password(cdcPrincipal(owner));
  }

  private String password(Principal principal) {
    return new String(passwords.get(principal));
  }

  DriverManagerDataSource runtimeSource(PostgreSQLContainer postgres, CdcOwner owner) {
    return source(postgres, owner == CdcOwner.RISK
        ? Principal.RISK_RUNTIME : Principal.ACCOUNT_RUNTIME);
  }

  DriverManagerDataSource migratorSource(PostgreSQLContainer postgres, CdcOwner owner) {
    return source(postgres, owner == CdcOwner.RISK
        ? Principal.RISK_MIGRATOR : Principal.ACCOUNT_MIGRATOR);
  }

  private DriverManagerDataSource source(PostgreSQLContainer postgres, Principal principal) {
    final var result = new DriverManagerDataSource(postgres.getJdbcUrl(),
        principal.role(), password(principal));
    result.setSchema(principal.schema());
    return result;
  }

  private Principal cdcPrincipal(CdcOwner owner) {
    return owner == CdcOwner.RISK ? Principal.RISK_CDC : Principal.ACCOUNT_CDC;
  }

  private static Connection connection(PostgreSQLContainer postgres, String user, String password)
      throws SQLException {
    return DriverManager.getConnection(postgres.getJdbcUrl(), user, password);
  }

  @Override
  public void close() {
    passwords.values().forEach(password -> Arrays.fill(password, '\0'));
  }
}
