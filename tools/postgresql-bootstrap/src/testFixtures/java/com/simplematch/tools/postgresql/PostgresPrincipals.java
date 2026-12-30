package com.simplematch.tools.postgresql;

import java.util.Objects;
import java.util.UUID;

/** Names and run identity shared by the native PostgreSQL test fixtures. */
public final class PostgresPrincipals {
  private PostgresPrincipals() {}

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
    MARKET_DATA_MIGRATOR("market_data_migrator", "market_data"),
    MARKET_DATA_RUNTIME("market_data_runtime", "market_data"),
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

    /** Returns the application identity independently of its durable PostgreSQL schema. */
    public String serviceId() {
      return switch (this) {
        case PERSISTENCE_MIGRATOR, PERSISTENCE_RUNTIME -> "trade-ledger";
        case QUERY_MIGRATOR, QUERY_RUNTIME -> "trading-query";
        case MARKET_DATA_MIGRATOR, MARKET_DATA_RUNTIME -> "market-data-service";
        default -> schema.replace('_', '-');
      };
    }

    /** Resolves an application to its existing schema owner. */
    public static Principal migratorForService(String service) {
      for (Principal principal : values()) {
        if (principal.role.endsWith("_migrator") && principal.serviceId().equals(service)) {
          return principal;
        }
      }
      throw new IllegalArgumentException("Unknown service: " + service);
    }

  }

}
