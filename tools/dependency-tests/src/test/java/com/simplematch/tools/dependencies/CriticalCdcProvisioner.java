package com.simplematch.tools.dependencies;

import com.simplematch.tools.postgresql.PostgresBootstrap;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresPublications;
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
          var rows = query.executeQuery("SELECT system_identifier::text FROM pg_control_system()")) {
        if (!rows.next()) {
          throw new IllegalStateException("Run-owned PostgreSQL system identity unavailable");
        }
        systemIdentifier = rows.getString(1);
      }
      final var ownership = new RunOwnership(identifier, postgres.getDatabaseName(), systemIdentifier);
      PostgresBootstrap.provision(admin, ownership, principal -> passwords.get(principal).clone());
      // CDC wire fixture only: the historical V1 migrations start with CREATE SCHEMA,
      // which requires database CREATE. Keep that privilege out of every migrator and
      // replication login; fresh nonprivileged migrations are certified separately.
      final var migration = new DriverManagerDataSource(postgres.getJdbcUrl(),
          postgres.getUsername(), postgres.getPassword());
      for (CdcOwner owner : CdcOwner.values()) {
        final Principal migrator = owner == CdcOwner.RISK
            ? Principal.RISK_MIGRATOR : Principal.ACCOUNT_MIGRATOR;
        FlywayOwners.connect(owner.service, migration).migrate();
        try (var statement = admin.createStatement()) {
          statement.execute("ALTER TABLE " + owner.schema()
              + ".outbox OWNER TO " + migrator.role());
        }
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
