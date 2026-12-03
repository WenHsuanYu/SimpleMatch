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

/** Ensures failed privileged role provisioning cannot commit an uncertain transaction. */
class PostgresBootstrapFailureTest {
  private static final UUID RUN = UUID.fromString("7257cf92-3fc6-4ec2-86ec-6166a1d2ec40");
  private static final RunOwnership OWNERSHIP = new RunOwnership(RUN,
      "simplematch_run_7257cf923fc64ec286ec6166a1d2ec40", "123456789012345678");

  @Test
  void originalProvisioningErrorSurvivesAutoCommitRestoreFailure() {
    final var restored = new AtomicBoolean();
    final SQLException failure = assertThrows(SQLException.class,
        () -> provision(failingConnection(false, restored)));

    assertEquals("42501", failure.getSQLState());
    assertTrue(restored.get());
    assertEquals(1, failure.getSuppressed().length);
    assertEquals("08006", ((SQLException) failure.getSuppressed()[0]).getSQLState());
    assertFalse(failure.toString().contains("private JDBC diagnostic"));
    assertFalse(failure.getSuppressed()[0].toString().contains("private JDBC diagnostic"));
  }

  @Test
  void failedRollbackNeverEnablesAutoCommitOnUnresolvedProvisioning() {
    final var restored = new AtomicBoolean();
    final SQLException failure = assertThrows(SQLException.class,
        () -> provision(failingConnection(true, restored)));

    assertEquals("42501", failure.getSQLState());
    assertFalse(restored.get());
    assertEquals(1, failure.getSuppressed().length);
    assertEquals("08007", ((SQLException) failure.getSuppressed()[0]).getSQLState());
    assertFalse(failure.getSuppressed()[0].toString().contains("private JDBC diagnostic"));
  }

  private static void provision(Connection administrator) throws SQLException {
    PostgresBootstrap.provision(administrator, OWNERSHIP,
        principal -> ("bootstrap-test-" + principal.name() + "-credential").toCharArray());
  }

  private static Connection failingConnection(boolean rollbackFails, AtomicBoolean restored) {
    return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
        new Class<?>[] {Connection.class}, (proxy, method, arguments) ->
            switch (method.getName()) {
              case "getAutoCommit" -> true;
              case "setAutoCommit" -> {
                if (Boolean.TRUE.equals(arguments[0])) {
                  restored.set(true);
                  throw new SQLException("private JDBC diagnostic", "08006");
                }
                yield null;
              }
              case "createStatement" ->
                  throw new SQLException("private JDBC diagnostic", "42501");
              case "rollback" -> {
                if (rollbackFails) {
                  throw new SQLException("private JDBC diagnostic", "08007");
                }
                yield null;
              }
              default -> throw new AssertionError("Unexpected JDBC operation: " + method.getName());
            });
  }
}
