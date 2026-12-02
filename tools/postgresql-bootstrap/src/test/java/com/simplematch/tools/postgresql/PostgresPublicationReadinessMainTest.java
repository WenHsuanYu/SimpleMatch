package com.simplematch.tools.postgresql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Public process-boundary coverage for fail-closed, secret-safe CDC readiness errors. */
class PostgresPublicationReadinessMainTest {
  @Test
  void startupGateRejectsInvalidConnectionWithoutLeakingInjectedCredentials()
      throws Exception {
    final String secret = "test-only-cdc-private-value";
    final var output = run(Map.of(
        "SIMPLEMATCH_BOOTSTRAP_JDBC_URL", "jdbc:unknown:disposable-fixture",
        "SIMPLEMATCH_BOOTSTRAP_ADMIN_PASSWORD", secret,
        "RISK_SERVICE_POSTGRES_PASSWORD", secret + "-risk",
        "ACCOUNT_SERVICE_POSTGRES_PASSWORD", secret + "-account"));
    assertEquals(1, output.exitCode());
    assertTrue(output.stdout().isBlank());
    assertEquals("Critical CDC startup prerequisites rejected",
        output.stderr().trim());
    assertFalse(output.stderr().contains(secret));
    assertFalse(output.stderr().contains("SQLException"));
  }

  @Test
  void startupGateRequiresDedicatedCredentialsBeforeAnyConnectionAttempt() throws Exception {
    final var output = run(Map.of(
        "RISK_SERVICE_POSTGRES_USER", ""));
    assertEquals(1, output.exitCode());
    assertTrue(output.stdout().isBlank());
    assertEquals("Critical CDC startup prerequisites rejected",
        output.stderr().trim());
  }

  private static Output run(Map<String, String> overrides) throws Exception {
    final String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    final String classpath = System.getProperty("postgresBootstrapMainClasspath");
    final var processBuilder = new ProcessBuilder(java, "-cp", classpath,
        PostgresPublicationReadinessMain.class.getName());
    final var environment = processBuilder.environment();
    environment.clear();
    environment.put("SIMPLEMATCH_BOOTSTRAP_RUN_ID",
        "f7aa9b49-b695-441a-a02f-302b4bc211b0");
    environment.put("SIMPLEMATCH_BOOTSTRAP_DATABASE",
        "simplematch_run_f7aa9b49b695441aa02f302b4bc211b0");
    environment.put("SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER", "123456789012345678");
    environment.put("SIMPLEMATCH_BOOTSTRAP_JDBC_URL", "jdbc:unknown:disposable-fixture");
    environment.put("SIMPLEMATCH_BOOTSTRAP_ADMIN_USER", "disposable-owner");
    environment.put("SIMPLEMATCH_BOOTSTRAP_ADMIN_PASSWORD", "test-only-owner-value");
    environment.put("RISK_SERVICE_POSTGRES_USER", "risk_service_cdc");
    environment.put("RISK_SERVICE_POSTGRES_PASSWORD", "test-only-risk-value");
    environment.put("ACCOUNT_SERVICE_POSTGRES_USER", "account_service_cdc");
    environment.put("ACCOUNT_SERVICE_POSTGRES_PASSWORD", "test-only-account-value");
    environment.putAll(overrides);
    final var process = processBuilder.start();
    try {
      if (!process.waitFor(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Readiness main failed to terminate");
      }
      return new Output(process.exitValue(),
          new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8),
          new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8));
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
  }

  private record Output(int exitCode, String stdout, String stderr) {}
}
