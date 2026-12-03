package com.simplematch.tools.postgresql;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

/** Entry point for PostgreSQL principals and empty schemas on disposable installations. */
public final class PostgresBootstrap {
  private PostgresBootstrap() {}

  /** Installation identity independently recorded by the disposable cluster's owner. */
  public record RunOwnership(UUID runId, String database, String systemIdentifier) {
    /** Refuses ambiguous names rather than allowing the bootstrap onto a shared database. */
    public RunOwnership {
      Objects.requireNonNull(runId);
      Objects.requireNonNull(database);
      Objects.requireNonNull(systemIdentifier);
      if (!database.equals("simplematch_run_" + runId.toString().replace("-", ""))
          || !systemIdentifier.matches("[0-9]{10,20}")) {
        throw new IllegalArgumentException("Invalid disposable database identity");
      }
    }
  }

  /** Dedicated logins: only migrators own their own service schema. */
  public enum Principal {
    RISK_MIGRATOR("risk_service_migrator", "risk_service"),
    RISK_RUNTIME("risk_service_runtime", "risk_service"),
    ACCOUNT_MIGRATOR("account_service_migrator", "account_service"),
    ACCOUNT_RUNTIME("account_service_runtime", "account_service"),
    PERSISTENCE_MIGRATOR("persistence_migrator", "persistence"),
    PERSISTENCE_RUNTIME("persistence_runtime", "persistence"),
    QUERY_MIGRATOR("query_service_migrator", "query_service"),
    QUERY_RUNTIME("query_service_runtime", "query_service"),
    QUICKFIX_MIGRATOR("quickfix_gateway_migrator", "quickfix_gateway"),
    QUICKFIX_RUNTIME("quickfix_gateway_runtime", "quickfix_gateway"),
    UNIFIED_MIGRATOR("unified_market_data_migrator", "unified_market_data"),
    UNIFIED_RUNTIME("unified_market_data_runtime", "unified_market_data"),
    RISK_CDC("risk_service_cdc", "risk_service"),
    ACCOUNT_CDC("account_service_cdc", "account_service");

    private final String role;
    private final String schema;

    Principal(String role, String schema) {
      this.role = role;
      this.schema = schema;
    }

    /** Returns the fixed role name used for SQL identifier construction. */
    public String role() {
      return role;
    }

    /** Returns the schema corresponding to the principal. */
    public String schema() {
      return schema;
    }

    boolean migrator() {
      return name().endsWith("_MIGRATOR");
    }

    boolean cdc() {
      return this == RISK_CDC || this == ACCOUNT_CDC;
    }
  }

  /** Supplies a fresh mutable password buffer that is cleared by the bootstrap. */
  @FunctionalInterface
  public interface Credentials {
    /** Returns a new password buffer for one principal. */
    char[] passwordFor(Principal principal);
  }

  /**
   * Creates and verifies roles, credential verifiers, and initially empty owned schemas.
   *
   * <p>The caller establishes exclusive lifecycle ownership of the database instance before
   * invoking this method. Cluster and database IDs are checked, but Docker ownership is not.
   * Object grants and publications are handled by subsequent authorization stages.
   * Discard the administrator connection after a failed rollback or auto-commit restoration;
   * the transaction state is uncertain and must not be reused.
   *
   * @param admin superuser connection to the run-owned database
   * @param ownership the run and cluster identifier from the independent resource owner
   * @param credentials ephemeral password buffers for every principal
   * @throws SQLException for a failed database operation, without any credential material
   */
  public static void provision(Connection admin, RunOwnership ownership, Credentials credentials)
      throws SQLException {
    BootstrapExecutor.provision(admin, ownership, credentials);
  }
}
