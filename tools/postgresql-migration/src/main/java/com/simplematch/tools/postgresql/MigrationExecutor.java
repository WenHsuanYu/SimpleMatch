package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;

/** Enforces the separate cluster-attestation, owner-migration and Runtime-authorization phases. */
final class MigrationExecutor {
  private MigrationExecutor() {}

  static int install(Connection administrator, RunOwnership ownership, DataSource migratorSource,
      Connection runtime, Owner owner, String location, Policy policy) throws SQLException {
    if (!administrator.getAutoCommit() || !runtime.getAutoCommit()) {
      throw new IllegalArgumentException("Installation requires fresh auto-commit sessions");
    }
    MigrationRunAttestation.verify(administrator, ownership);
    return installAfterBootstrap(ownership, migratorSource, runtime, owner, location, policy);
  }

  static int installAfterBootstrap(RunOwnership ownership, DataSource migratorSource,
      Connection runtime, Owner owner, String location, Policy policy) throws SQLException {
    if (!runtime.getAutoCommit()) {
      throw new IllegalArgumentException(
          "Installation requires a fresh auto-commit Runtime session");
    }
    final var verifiedSource = new VerifiedMigratorDataSource(
        migratorSource, owner, ownership);
    try (var migrator = verifiedSource.getConnection()) {
      MigrationSchemaGuard.verifyRoleIdentity(runtime, owner.runtimeRole(),
          owner.schema(), ownership, false);
      MigrationGrants.verifyDefaults(migrator);
      final boolean previouslyInstalled = MigrationSchemaGuard.historyExists(migrator, owner);
      if (!previouslyInstalled) {
        MigrationSchemaGuard.requireEmptySchema(migrator, owner.schema());
      } else {
        MigrationGrants.verify(migrator, runtime, owner, policy);
      }
      return migrate(verifiedSource, migrator, runtime, owner, location, policy,
          previouslyInstalled);
    }
  }

  private static int migrate(DataSource source, Connection migrator, Connection runtime,
      Owner owner, String location, Policy policy, boolean previouslyInstalled)
      throws SQLException {
    final Flyway flyway = Flyway.configure()
        .dataSource(source)
        .locations(location)
        .schemas(owner.schema())
        .defaultSchema(owner.schema())
        .baselineOnMigrate(false)
        .cleanDisabled(true)
        .createSchemas(false)
        .validateOnMigrate(true)
        .failOnMissingLocations(true)
        .load();
    try {
      if (previouslyInstalled) {
        requireCurrentHistory(flyway);
      }
      final var result = flyway.migrate();
      flyway.validate();
      MigrationSchemaGuard.verifyRoleBoundaries(migrator, owner);
      MigrationGrants.verifyDefaults(migrator);
      finalizeInstallation(migrator, owner, policy,
          previouslyInstalled, result.migrationsExecuted);
      MigrationGrants.verify(migrator, runtime, owner, policy);
      return result.migrationsExecuted;
    } catch (FlywayException exception) {
      throw new IllegalStateException("Versioned owner migration rejected");
    }
  }

  private static void finalizeInstallation(Connection migrator, Owner owner, Policy policy,
      boolean previouslyInstalled, int migrationCount) throws SQLException {
    if (previouslyInstalled) {
      if (migrationCount != 0) {
        throw new IllegalStateException("Previously installed owner attempted a new migration");
      }
      return;
    }
    if (migrationCount < 1 || !MigrationSchemaGuard.historyExists(migrator, owner)) {
      throw new IllegalStateException("Missing installed versioned Flyway history");
    }
    MigrationGrants.authorize(migrator, owner, policy);
  }

  private static void requireCurrentHistory(Flyway flyway) {
    flyway.validate();
    if (flyway.info().pending().length != 0) {
      throw new IllegalStateException("Migration history is not the current installed version");
    }
  }

}
