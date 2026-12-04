package com.simplematch.tools.postgresql;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.UUID;

/** Controlled one-shot bootstrap entry point with environment-injected credentials. */
public final class PostgresBootstrapMain {
  private PostgresBootstrapMain() {}

  /**
   * Runs a privileged bootstrap against a separately attested disposable PostgreSQL instance.
   *
   * <p>Do not pass secrets in process arguments, SQL files, or Gradle properties. The caller
   * must establish run ownership independently and inject all identities and secrets.
   *
   * @param args must be empty; secrets are never accepted on the command line
   */
  public static void main(String[] args) {
    final var output = System.out;
    final var error = System.err;
    try {
      if (args.length != 0) {
        throw new IllegalArgumentException("Command-line arguments are not supported");
      }
      final var ownership = new PostgresBootstrap.RunOwnership(
          UUID.fromString(required("SIMPLEMATCH_BOOTSTRAP_RUN_ID")),
          required("SIMPLEMATCH_BOOTSTRAP_DATABASE"),
          required("SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER"));
      final String url = required("SIMPLEMATCH_BOOTSTRAP_JDBC_URL");
      final String adminUser = required("SIMPLEMATCH_BOOTSTRAP_ADMIN_USER");
      final String adminPassword = required("SIMPLEMATCH_BOOTSTRAP_ADMIN_PASSWORD");
      try (var admin = DriverManager.getConnection(url, adminUser, adminPassword)) {
        PostgresBootstrap.provision(admin, ownership,
            principal -> required("SIMPLEMATCH_PG_" + principal.name() + "_PASSWORD")
                .toCharArray());
      }
      output.println("PostgreSQL role and schema inventory verified");
    } catch (SQLException | RuntimeException exception) {
      error.println("PostgreSQL bootstrap rejected; no credential details emitted");
      System.exit(1);
    }
  }

  private static String required(String key) {
    final String value = System.getenv(key);
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("Missing required injected configuration");
    }
    return value;
  }
}
