package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KubernetesSourceTest {
  @TempDir Path repository;

  @Test
  void stagingTheSameFilesDoesNotChangeTheirSourceIdentity() throws Exception {
    final var commands = new BoundedCommand(repository, Map.of());
    commands.run(List.of("git", "init", "--quiet"), "", Duration.ofSeconds(5)).checked();
    final Path runtime = repository.resolve("services/account-service/src/main/java/Service.java");
    final Path scenario = repository.resolve("tools/kubernetes-tests/src/test/java/Scenario.java");
    Files.createDirectories(runtime.getParent());
    Files.createDirectories(scenario.getParent());
    Files.writeString(runtime, "unchanged runtime source");
    Files.writeString(scenario, "unchanged actual assertion");
    commands.run(List.of("git", "add", runtime.toString()), "", Duration.ofSeconds(5)).checked();
    final String before = KubernetesSource.verificationFingerprint(repository, commands);
    commands.run(List.of("git", "add", "."), "", Duration.ofSeconds(5)).checked();
    assertEquals(before, KubernetesSource.verificationFingerprint(repository, commands));
  }

  @Test
  void executedProjectMetadataAndWrapperChangeTheRuntimeImageIdentity() throws Exception {
    final var commands = new BoundedCommand(repository, Map.of());
    commands.run(List.of("git", "init", "--quiet"), "", Duration.ofSeconds(5)).checked();
    for (String name :
        List.of(
            "tools/kubernetes-tests/build.gradle.kts",
            "gradle.lockfile",
            "gradlew",
            "settings-gradle.lockfile",
            "CMakePresets.json",
            "cmake/NativeOptions.cmake",
            "services/query-service/build.gradle.kts",
            "tools/other/gradle.lockfile",
            "tools/postgresql-bootstrap/src/main/java/"
                + "com/simplematch/tools/postgresql/BootstrapSql.java",
            "tools/postgresql-migration/src/main/java/"
                + "com/simplematch/tools/postgresql/MigrationExecutor.java",
            "services/quickfix-gateway/src/main/java/Gateway.java",
            "services/persistence/src/main/java/Persistence.java",
            "services/market-data-projection/src/main/java/Projection.java",
            "services/marketdata-streamer/src/main/java/Streamer.java",
            "services/query-service/src/main/java/Query.java")) {
      final Path file = repository.resolve(name);
      Files.createDirectories(file.getParent());
      final String before = KubernetesSource.fingerprint(repository, commands);
      Files.writeString(file, "executed build input");
      assertNotEquals(before, KubernetesSource.fingerprint(repository, commands), name);
    }
  }

  @Test
  void unifiedSourceAndMigrationChangesInvalidateRuntimeAndVerificationIdentities()
      throws Exception {
    final var commands = new BoundedCommand(repository, Map.of());
    commands.run(List.of("git", "init", "--quiet"), "", Duration.ofSeconds(5)).checked();
    for (String name : List.of(
        "services/unified-market-data/src/main/java/com/simplematch/unifiedmarketdata/Owner.java",
        "services/unified-market-data/src/main/resources/db/migration/unified-market-data/"
            + "V1__create_unified_market_data.sql")) {
      final Path file = repository.resolve(name);
      Files.createDirectories(file.getParent());
      final String runtimeBefore = KubernetesSource.fingerprint(repository, commands);
      final String verificationBefore = KubernetesSource.verificationFingerprint(repository,
          commands);
      Files.writeString(file, "changed Unified runtime input");
      assertNotEquals(runtimeBefore, KubernetesSource.fingerprint(repository, commands), name);
      assertNotEquals(verificationBefore,
          KubernetesSource.verificationFingerprint(repository, commands), name);
    }
  }

  @Test
  void recordsHostScenarioChangesWithoutInvalidatingUnchangedRuntimeBuildInputs() throws Exception {
    final var commands = new BoundedCommand(repository, Map.of());
    commands.run(List.of("git", "init", "--quiet"), "", Duration.ofSeconds(5)).checked();
    for (String name :
        List.of(
            "tools/kubernetes-tests/src/test/java/Scenario.java",
            "scripts/end-to-end/critical-consumers/sql/resting-buy-admission.sql",
            "tools/recovery-evidence-verifier/src/main/java/"
                + "com/simplematch/tools/recovery/Verifier.java",
            "services/quickfix-gateway/src/testFixtures/java/PreparedFixSubmission.java")) {
      final Path scenario = repository.resolve(name);
      Files.createDirectories(scenario.getParent());
      Files.writeString(scenario, "initial scenario");
      final String runtime = KubernetesSource.fingerprint(repository, commands);
      final String verification = KubernetesSource.verificationFingerprint(repository, commands);
      Files.writeString(scenario, "changed actual assertion");
      assertEquals(runtime, KubernetesSource.fingerprint(repository, commands), name);
      assertNotEquals(
          verification, KubernetesSource.verificationFingerprint(repository, commands), name);
    }
  }
}
