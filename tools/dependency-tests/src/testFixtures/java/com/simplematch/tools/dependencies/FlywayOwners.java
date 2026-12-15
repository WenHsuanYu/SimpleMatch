package com.simplematch.tools.dependencies;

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
    final String schema = owner.replace('-', '_');
    return Flyway.configure()
        .schemas(schema)
        .createSchemas(false)
        .locations("filesystem:" + root().resolve("services/" + owner
            + "/src/main/resources/db/migration/" + owner))
        .dataSource(source)
        .load();
  }
}
