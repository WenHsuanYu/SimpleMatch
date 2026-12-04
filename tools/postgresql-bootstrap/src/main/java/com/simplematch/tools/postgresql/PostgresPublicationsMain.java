package com.simplematch.tools.postgresql;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.UUID;

/** One-shot, environment-injected administrator phase for critical CDC publications. */
public final class PostgresPublicationsMain {
  private PostgresPublicationsMain() {}

  /**
   * Installs or verifies exact Risk/Account publications after the Flyway and grant phases.
   *
   * @param args must be empty; credentials never travel through process arguments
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
      try (var admin = DriverManager.getConnection(
          required("SIMPLEMATCH_BOOTSTRAP_JDBC_URL"),
          required("SIMPLEMATCH_BOOTSTRAP_ADMIN_USER"),
          required("SIMPLEMATCH_BOOTSTRAP_ADMIN_PASSWORD"))) {
        PostgresPublications.provision(admin, ownership);
      }
      output.println("Critical CDC publication and role inventory verified");
    } catch (SQLException | RuntimeException exception) {
      error.println("Critical CDC publication phase rejected; no credential details emitted");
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
