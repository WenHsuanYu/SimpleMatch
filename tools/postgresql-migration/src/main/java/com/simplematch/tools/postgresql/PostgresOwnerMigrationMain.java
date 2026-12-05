package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.UUID;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.postgresql.ds.PGSimpleDataSource;

/** Runs a single owner Flyway V1 and exact Runtime grants using only restricted SQL logins. */
public final class PostgresOwnerMigrationMain {
  private static final Logger LOGGER = Logger.getLogger(PostgresOwnerMigrationMain.class.getName());

  private PostgresOwnerMigrationMain() {}

  /** Runs one prebootstrapped owner's V1 migrations; exits nonzero when prerequisites fail. */
  public static void main(String[] args) {
    String phase = "validate-inputs";
    try {
      if (args.length != 0) {
        throw new IllegalArgumentException("Migration takes no command-line arguments");
      }
      final var owner = Owner.valueOf(required("SIMPLEMATCH_MIGRATION_OWNER"));
      final var run = new RunOwnership(
          UUID.fromString(required("SIMPLEMATCH_BOOTSTRAP_RUN_ID")),
          required("SIMPLEMATCH_BOOTSTRAP_DATABASE"),
          required("SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER"));
      final String jdbcUrl = required("SIMPLEMATCH_POSTGRES_JDBC_URL");
      final var migrator = new PGSimpleDataSource();
      migrator.setURL(jdbcUrl);
      migrator.setUser(owner.migratorRole());
      migrator.setPassword(required("SIMPLEMATCH_OWNER_MIGRATOR_PASSWORD"));
      final String runtimePassword = required("SIMPLEMATCH_OWNER_RUNTIME_PASSWORD");
      final var service = owner.serviceId();
      final Path migrations = Path.of("services", service, "src", "main", "resources", "db",
          "migration", service).toAbsolutePath().normalize();
      if (!Files.isDirectory(migrations)) {
        throw new IllegalArgumentException("Missing current service V1 migrations");
      }
      phase = "authenticate-runtime";
      try (var runtime = DriverManager.getConnection(jdbcUrl, owner.runtimeRole(),
          runtimePassword)) {
        phase = "migrate-and-authorize";
        PostgresMigration.installAfterBootstrap(run, migrator, runtime, owner,
            "filesystem:" + migrations, policy(owner));
      }
      LOGGER.info("Owner Flyway and Runtime grants verified");
    } catch (SQLException | RuntimeException rejected) {
      final String sqlState = rejected instanceof SQLException sql
          ? " SQLSTATE=" + sql.getSQLState() : "";
      if (LOGGER.isLoggable(Level.SEVERE)) {
        LOGGER.severe("Owner migration rejected during " + phase + " ("
            + rejected.getClass().getSimpleName() + sqlState + ")");
      }
      System.exit(1);
    }
  }

  private static String required(String name) {
    final String value = System.getenv(name);
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("Required injected migration input is missing");
    }
    return value;
  }

  private static Policy policy(Owner owner) {
    return switch (owner) {
      case RISK -> RiskRuntimeGrants.current();
      case ACCOUNT -> AccountRuntimeGrants.current();
      case PERSISTENCE -> PersistenceRuntimeGrants.current();
      case QUERY -> QueryRuntimeGrants.current();
      case QUICKFIX -> QuickFixRuntimeGrants.current();
      case UNIFIED -> UnifiedRuntimeGrants.current();
    };
  }
}
