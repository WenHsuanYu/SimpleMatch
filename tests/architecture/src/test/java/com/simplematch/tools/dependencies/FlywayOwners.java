package com.simplematch.tools.dependencies;

import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.nio.file.Path;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;

/** Loads service migrations for the existing PostgreSQL contract tests. */
final class FlywayOwners {
  private FlywayOwners() {}

  static Path root() {
    return Path.of(System.getProperty("dependencyRepoRoot"));
  }

  static Flyway connect(String owner, DataSource source) {
    final String schema = Principal.migratorForService(owner).schema();
    return Flyway.configure()
        .schemas(schema)
        .createSchemas(false)
        .locations("filesystem:" + root().resolve("services/" + owner
            + "/src/main/resources/db/migration/" + owner))
        .dataSource(source)
        .load();
  }
}
