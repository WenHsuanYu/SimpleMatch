package com.simplematch.tools.dependencies;

import com.simplematch.tools.postgresql.AccountRuntimeGrants;
import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration;
import com.simplematch.tools.postgresql.PostgresPublications;
import com.simplematch.tools.postgresql.RiskRuntimeGrants;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.UUID;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Run-owned PostgreSQL bootstrap, owner Flyway, and authenticated critical CDC startup gate. */
final class CriticalCdcProvisioner implements AutoCloseable {
  enum Drift { NONE, MISSING_PUBLICATION, BROAD_PUBLICATION, REVOKED_SELECT }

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

  void install(PostgreSQLContainer postgres, String runId) throws Exception {
    final UUID identifier = UUID.fromString(runId);
    try (var admin = connection(postgres, postgres.getUsername(), postgres.getPassword())) {
      final String systemIdentifier;
      try (var query = admin.createStatement();
          var rows =
              query.executeQuery("SELECT system_identifier::text FROM pg_control_system()")) {
        if (!rows.next()) {
          throw new IllegalStateException("Run-owned PostgreSQL system identity unavailable");
        }
        systemIdentifier = rows.getString(1);
      }
      final var ownership =
          new RunOwnership(identifier, postgres.getDatabaseName(), systemIdentifier);
      PostgresBootstrap.provision(admin, ownership, principal -> passwords.get(principal).clone());
      // Risk is installed through its actual nonprivileged V1 and production grants.
      final var riskMigrator = source(postgres, Principal.RISK_MIGRATOR);
      try (var riskRuntime = connection(postgres, Principal.RISK_RUNTIME.role(),
          password(Principal.RISK_RUNTIME))) {
        PostgresMigration.install(admin, ownership, riskMigrator, riskRuntime,
            PostgresMigration.Owner.RISK, "classpath:db/migration/risk-service",
            RiskRuntimeGrants.current());
      }
      try (var accountRuntime = connection(postgres, Principal.ACCOUNT_RUNTIME.role(),
          password(Principal.ACCOUNT_RUNTIME))) {
        PostgresMigration.install(admin, ownership, source(postgres, Principal.ACCOUNT_MIGRATOR),
            accountRuntime, PostgresMigration.Owner.ACCOUNT,
            "classpath:db/migration/account-service", AccountRuntimeGrants.current());
      }
      PostgresPublications.provision(admin, ownership);
      introduceDrift(admin);
      try (var risk = connection(postgres, Principal.RISK_CDC.role(),
              password(Principal.RISK_CDC));
          var account = connection(postgres, Principal.ACCOUNT_CDC.role(),
              password(Principal.ACCOUNT_CDC))) {
        PostgresPublications.verifyConnectorReadiness(admin, ownership, risk, account);
      }
    }
  }

  private void introduceDrift(Connection admin) throws SQLException {
    if (drift == Drift.NONE) {
      return;
    }
    try (var statement = admin.createStatement()) {
      if (drift == Drift.MISSING_PUBLICATION) {
        statement.execute("DROP PUBLICATION dbz_risk_service_outbox");
      } else if (drift == Drift.BROAD_PUBLICATION) {
        statement.execute("ALTER PUBLICATION dbz_risk_service_outbox "
            + "SET (publish = 'insert,update')");
      } else {
        statement.execute("REVOKE SELECT ON risk_service.outbox FROM risk_service_cdc");
      }
    }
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
