package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Credentials;
import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.Objects;
import java.util.logging.Level;
import java.util.logging.LogManager;

/** Owns the privileged, fail-closed transaction and explicit logging policy. */
final class BootstrapExecutor {
  private BootstrapExecutor() {}

  static void provision(Connection admin, RunOwnership ownership, Credentials credentials)
      throws SQLException {
    Objects.requireNonNull(admin);
    Objects.requireNonNull(ownership);
    Objects.requireNonNull(credentials);
    final var passwords = readCredentials(credentials);
    try {
      runTransaction(admin, ownership, passwords);
    } finally {
      passwords.values().forEach(value -> Arrays.fill(value, '\0'));
    }
  }

  private static EnumMap<Principal, char[]> readCredentials(Credentials credentials) {
    final var passwords = new EnumMap<Principal, char[]>(Principal.class);
    try {
      for (var principal : Principal.values()) {
        final char[] password = Objects.requireNonNull(credentials.passwordFor(principal));
        passwords.put(principal, password);
        if (password.length < 20 || password.length > 1024) {
          throw new IllegalArgumentException("Invalid bootstrap credential length");
        }
      }
      ScramVerifier.requireDistinct(passwords.values());
      return passwords;
    } catch (RuntimeException exception) {
      passwords.values().forEach(value -> Arrays.fill(value, '\0'));
      throw new IllegalArgumentException("Invalid bootstrap credentials");
    }
  }

  private static void runTransaction(Connection admin, RunOwnership ownership,
      EnumMap<Principal, char[]> passwords) throws SQLException {
    if (!admin.getAutoCommit()) {
      throw new IllegalArgumentException("Bootstrap needs a fresh auto-commit connection");
    }
    admin.setAutoCommit(false);
    try {
      rejectJdbcTracing();
      checkOwnedCluster(admin, ownership);
      disableSensitiveStatementLogging(admin);
      if (BootstrapSql.schemaExists(admin, BootstrapCatalog.METADATA_SCHEMA)) {
        BootstrapCatalog.verifyExisting(admin, ownership, passwords);
      } else {
        BootstrapCatalog.verifyFresh(admin);
        BootstrapCatalog.createFresh(admin, ownership, passwords);
        BootstrapCatalog.verifyExisting(admin, ownership, passwords);
      }
      admin.commit();
    } catch (SQLException failure) {
      final SQLException rejected = redactedFailure("PostgreSQL bootstrap rejected", failure);
      rollbackAndRestore(admin, rejected);
      throw rejected;
    } catch (RuntimeException failure) {
      // The original driver message may contain a credential or SQL parameter.
      final var rejected = new IllegalStateException("PostgreSQL bootstrap rejected");
      rollbackAndRestore(admin, rejected);
      throw rejected;
    }
    restoreAutoCommit(admin);
  }

  private static void rollbackAndRestore(Connection admin, Exception failure) {
    try {
      admin.rollback();
    } catch (SQLException rollbackFailure) {
      failure.addSuppressed(redactedFailure("Bootstrap rollback failed", rollbackFailure));
      // Restoring auto-commit could commit the still-unresolved transaction.
      return;
    }
    try {
      restoreAutoCommit(admin);
    } catch (SQLException restoreFailure) {
      failure.addSuppressed(restoreFailure);
    }
  }

  private static void restoreAutoCommit(Connection admin) throws SQLException {
    try {
      admin.setAutoCommit(true);
    } catch (SQLException failure) {
      throw redactedFailure("Bootstrap auto-commit restore failed", failure);
    }
  }

  private static SQLException redactedFailure(String message, SQLException failure) {
    return new SQLException(message + " (SQLSTATE " + failure.getSQLState() + ")",
        failure.getSQLState());
  }

  private static void rejectJdbcTracing() {
    final LogManager logging = LogManager.getLogManager();
    if (java.util.logging.Logger.getLogger("org.postgresql").isLoggable(Level.FINEST)) {
      throw new IllegalStateException("JDBC trace logging is unsafe for credential provisioning");
    }
    final var names = logging.getLoggerNames();
    while (names.hasMoreElements()) {
      final String name = names.nextElement();
      if (name.startsWith("org.postgresql") && logging.getLogger(name) != null
          && logging.getLogger(name).isLoggable(Level.FINEST)) {
        throw new IllegalStateException("JDBC trace logging is unsafe for credential provisioning");
      }
    }
  }

  static void checkOwnedCluster(Connection admin, RunOwnership ownership)
      throws SQLException {
    try (var statement = admin.createStatement();
        var rows = statement.executeQuery(
            "SELECT current_database(), system_identifier::text, "
                + "current_setting('is_superuser'), pg_is_in_recovery(), "
                + "current_setting('shared_preload_libraries'), "
                + "current_setting('session_preload_libraries'), "
                + "current_setting('local_preload_libraries'), "
                + "(SELECT pg_get_userbyid(datdba) FROM pg_database "
                + "WHERE datname=current_database()), session_user, "
                + "current_setting('cluster_name'), "
                + "(SELECT source FROM pg_settings "
                + "WHERE name='cluster_name'), "
                + "current_setting('server_version_num')::integer "
                + "FROM pg_control_system()")) {
      if (!rows.next() || !trustedCluster(rows, ownership)) {
        throw new IllegalStateException("Unattested or instrumented PostgreSQL cluster");
      }
    }
    if (BootstrapSql.count(admin,
        "SELECT count(*) FROM pg_extension WHERE extname='pgaudit'") != 0) {
      throw new IllegalStateException("Audit extension is not certified for secret provisioning");
    }
  }

  private static boolean trustedCluster(ResultSet rows, RunOwnership ownership)
      throws SQLException {
    final boolean correctIdentity = ownership.database().equals(rows.getString(1))
        && ownership.systemIdentifier().equals(rows.getString(2));
    final boolean privileged = "on".equals(rows.getString(3)) && !rows.getBoolean(4)
        && rows.getString(8).equals(rows.getString(9));
    final boolean noExtensions = rows.getString(5).isBlank()
        && rows.getString(6).isBlank() && rows.getString(7).isBlank();
    final boolean runOwned = ownership.database().equals(rows.getString(10))
        && "command line".equals(rows.getString(11));
    return correctIdentity && privileged && noExtensions && runOwned
        && rows.getInt(12) == 180_004;
  }

  private static void disableSensitiveStatementLogging(Connection admin) throws SQLException {
    try (var statement = admin.createStatement()) {
      statement.execute("SET LOCAL log_statement = 'none'");
      statement.execute("SET LOCAL log_min_duration_statement = -1");
      statement.execute("SET LOCAL log_min_duration_sample = -1");
      statement.execute("SET LOCAL log_min_error_statement = 'panic'");
      statement.execute("SET LOCAL log_parameter_max_length = 0");
      statement.execute("SET LOCAL log_parameter_max_length_on_error = 0");
      statement.execute("SET LOCAL log_transaction_sample_rate = 0");
    }
    try (var statement = admin.createStatement();
        var rows = statement.executeQuery(
            "SELECT current_setting('log_statement'), "
                + "current_setting('log_min_duration_statement'), "
                + "current_setting('log_min_error_statement'), "
                + "current_setting('log_parameter_max_length'), "
                + "current_setting('log_parameter_max_length_on_error')")) {
      if (!rows.next() || !"none".equals(rows.getString(1))
          || !"-1".equals(rows.getString(2)) || !"panic".equals(rows.getString(3))
          || !"0".equals(rows.getString(4)) || !"0".equals(rows.getString(5))) {
        throw new IllegalStateException("Secret logging settings not enforced");
      }
    }
  }
}
