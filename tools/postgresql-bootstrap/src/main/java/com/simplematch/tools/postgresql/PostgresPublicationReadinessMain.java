package com.simplematch.tools.postgresql;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.UUID;

/** One-shot pre-connector gate: validates precreated publications and both real CDC logins. */
public final class PostgresPublicationReadinessMain {
  private PostgresPublicationReadinessMain() {}

  /**
   * Checks publication inventory and two restricted logins without changing database state.
   *
   * <p>Run after privileged publication provisioning and before starting or
   * registering either connector. Inputs come only from an approved environment
   * injection mechanism, never process arguments or Gradle properties.
   *
   * @param args must be empty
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
      final String riskUser = required("RISK_SERVICE_POSTGRES_USER");
      final String riskPassword = required("RISK_SERVICE_POSTGRES_PASSWORD");
      final String accountUser = required("ACCOUNT_SERVICE_POSTGRES_USER");
      final String accountPassword = required("ACCOUNT_SERVICE_POSTGRES_PASSWORD");
      try (var admin = DriverManager.getConnection(url, adminUser, adminPassword);
          var riskCdc = DriverManager.getConnection(url, riskUser, riskPassword);
          var accountCdc = DriverManager.getConnection(url, accountUser, accountPassword)) {
        PostgresPublications.verifyConnectorReadiness(admin, ownership, riskCdc, accountCdc);
      }
      output.println("Critical CDC startup prerequisites verified");
    } catch (SQLException | RuntimeException rejected) {
      error.println("Critical CDC startup prerequisites rejected");
      System.exit(1);
    }
  }

  private static String required(String name) {
    final String value = System.getenv(name);
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("Missing required injected configuration");
    }
    return value;
  }
}
