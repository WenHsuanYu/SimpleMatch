package com.simplematch.tools.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** JDBC failure-boundary coverage for the public publication transaction. */
class PostgresPublicationsFailureTest {
  private static final RunOwnership OWNERSHIP = new RunOwnership(
      UUID.fromString("f7aa9b49-b695-441a-a02f-302b4bc211b0"),
      "simplematch_run_f7aa9b49b695441aa02f302b4bc211b0", "123456789012345678");

  @Test
  void provisioningFailureSurvivesAutoCommitRestoreFailure() {
    final var restoreAttempted = new AtomicBoolean();
    final Connection connection = failingConnection(false, restoreAttempted);

    final SQLException failure = assertThrows(SQLException.class,
        () -> PostgresPublications.provision(connection, OWNERSHIP));

    assertEquals("42501", failure.getSQLState());
    assertTrue(restoreAttempted.get());
    assertEquals(1, failure.getSuppressed().length);
    assertEquals("08006", ((SQLException) failure.getSuppressed()[0]).getSQLState());
    assertFalse(failure.getSuppressed()[0].getMessage().contains("driver diagnostic"));
  }

  @Test
  void failedRollbackNeverRestoresAutoCommitOnUnresolvedTransaction() {
    final var restoreAttempted = new AtomicBoolean();
    final Connection connection = failingConnection(true, restoreAttempted);

    final SQLException failure = assertThrows(SQLException.class,
        () -> PostgresPublications.provision(connection, OWNERSHIP));

    assertEquals("42501", failure.getSQLState());
    assertFalse(restoreAttempted.get());
    assertEquals(1, failure.getSuppressed().length);
    assertEquals("08007", ((SQLException) failure.getSuppressed()[0]).getSQLState());
    assertFalse(failure.getSuppressed()[0].getMessage().contains("driver diagnostic"));
  }

  private static Connection failingConnection(boolean rollbackFails,
      AtomicBoolean restoreAttempted) {
    return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
        new Class<?>[] {Connection.class}, (proxy, method, arguments) -> {
          return switch (method.getName()) {
            case "getAutoCommit" -> true;
            case "setAutoCommit" -> {
              if (Boolean.TRUE.equals(arguments[0])) {
                restoreAttempted.set(true);
                throw new SQLException("driver diagnostic", "08006");
              }
              yield null;
            }
            case "createStatement" -> throw new SQLException("driver diagnostic", "42501");
            case "rollback" -> {
              if (rollbackFails) {
                throw new SQLException("driver diagnostic", "08007");
              }
              yield null;
            }
            default -> throw new AssertionError("Unexpected JDBC operation: " + method.getName());
          };
        });
  }
}
