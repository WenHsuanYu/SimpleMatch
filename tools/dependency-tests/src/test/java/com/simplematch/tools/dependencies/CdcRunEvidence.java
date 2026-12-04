package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.github.dockerjava.api.exception.NotFoundException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import org.testcontainers.containers.GenericContainer;

/** Captures observed identities and writes success only after exact owned-resource cleanup. */
final class CdcRunEvidence {
  private ObjectNode report;
  private final List<String> containers = new ArrayList<>();
  private final Set<String> volumes = new TreeSet<>();
  private final String network;
  private final Path directory;

  CdcRunEvidence(CdcEnvironment environment) throws Exception {
    this(FlywayOwners.root().resolve(
            "tools/dependency-tests/build/reports/dependency-tests/cdc/" + environment.runId),
        new ObjectMapper().createObjectNode(), environment.network.getId());
    final SourceIdentity source = environment.sourceIdentity();
    source.requireUnchanged(captureSource(environment.workers.size() == 2));
    final var mapper = new ObjectMapper();
    report.setAll(
        mapper
            .createObjectNode()
            .put("schema_version", 1)
            .put("run_id", environment.runId)
            .put("replication_factor", environment.replication)
            .put("source_revision", source.revision())
            .put("worktree_dirty", source.dirty())
            .put("source_input_sha256", source.fingerprint())
            .put("source_captured_before_startup_at", source.capturedAt().toString())
            .put("observed_at", Instant.now().toString()));
    report.put("network_id", network);
    final var images = report.putArray("containers");
    final var owned = new ArrayList<GenericContainer<?>>();
    owned.add(environment.postgres);
    owned.addAll(environment.brokers);
    owned.addAll(environment.allWorkers());
    for (var container : owned) {
      final var observed =
          container.getDockerClient().inspectContainerCmd(container.getContainerId()).exec();
      assertEquals(environment.runId, observed.getConfig().getLabels().get("simplematch.run"),
          "CDC evidence container has a different owner");
      containers.add(observed.getId());
      for (var mount : observed.getMounts()) {
        if (mount.getName() != null && !mount.getName().isBlank()) {
          volumes.add(mount.getName());
        }
      }
      final var image =
          images
              .addObject()
              .put("container_id", observed.getId())
              .put("image_reference", observed.getConfig().getImage())
              .put("image_config_id", observed.getImageId());
      final var digests = image.putArray("repository_digests");
      final var actual =
          container
              .getDockerClient()
              .inspectImageCmd(observed.getImageId())
              .exec()
              .getRepoDigests();
      if (actual != null) {
        actual.forEach(digests::add);
      }
    }
    final var ownedVolumes = report.putArray("volume_ids");
    volumes.forEach(ownedVolumes::add);
  }

  /** Uses the same reporting implementation for an observed run and a persisted audit. */
  CdcRunEvidence(Path directory, ObjectNode report, String network) {
    this.directory = directory;
    this.report = report.deepCopy();
    this.network = network;
  }

  void capture(JsonNode capture) {
    report.set("capture_boundary", capture.deepCopy());
  }

  void projectionAssignments(JsonNode assignments) {
    report.set("projection_assignments", assignments.deepCopy());
  }

  /** Persists intermediate observations even if a later recovery assertion fails. */
  void recoveryPhase(String phase, JsonNode observation) throws Exception {
    final ObjectNode candidate = report.deepCopy();
    candidate.withObjectProperty("recovery_phases").set(phase, observation.deepCopy());
    publish("progress.json", candidate);
  }

  void failed(CdcEnvironment environment, Throwable failure) throws Exception {
    final ObjectNode candidate = report.deepCopy();
    candidate.put("status", "FAIL").put("failure_type", failure.getClass().getName());
    try {
      verifyCleanup(environment);
      candidate.put("cleanup", "COMPLETE");
    } catch (AssertionError | RuntimeException cleanupFailure) {
      candidate.put("cleanup", "FAILED");
      suppressCleanupFailure(failure, cleanupFailure);
    }
    publish("failure.json", candidate);
  }

  void complete(CdcEnvironment environment, KafkaPublication kafka) throws Exception {
    complete(environment, kafka.publications());
  }

  void complete(CdcEnvironment environment, List<JsonNode> publications)
      throws Exception {
    verifyCleanup(environment);
    final SourceIdentity finalSource = captureSource(environment.workers.size() == 2);
    environment.sourceIdentity().requireUnchanged(finalSource);
    final ObjectNode candidate = report.deepCopy();
    candidate.put("cleanup", "COMPLETE").put("status", "PASS")
        .put("source_revision_after", finalSource.revision())
        .put("source_input_sha256_after", finalSource.fingerprint());
    final var events = candidate.putArray("publications");
    publications.forEach(publication -> events.add(publication.deepCopy()));
    publish("report.json", candidate);
    System.out.println(
        "CDC run "
            + environment.runId
            + " RF"
            + environment.replication
            + " passed with verified cleanup");
  }

  private void verifyCleanup(CdcEnvironment environment) {
    final var docker = environment.postgres.getDockerClient();
    for (String id : containers) {
      assertThrows(
          NotFoundException.class,
          () -> docker.inspectContainerCmd(id).exec(),
          "Owned container survived cleanup");
    }
    assertThrows(
        NotFoundException.class,
        () -> docker.inspectNetworkCmd().withNetworkId(network).exec(),
        "Owned network survived cleanup");
    for (String volume : volumes) {
      assertThrows(NotFoundException.class, () -> docker.inspectVolumeCmd(volume).exec(),
          "Owned volume survived cleanup");
    }
  }

  /** Publishes complete JSON atomically, then accepts the snapshot. No power-loss guarantee. */
  private void publish(String filename, ObjectNode candidate) throws Exception {
    Files.createDirectories(directory);
    final Path pending = Files.createTempFile(directory, "." + filename + ".", ".tmp");
    try {
      new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(pending.toFile(), candidate);
      try (var channel = FileChannel.open(pending, StandardOpenOption.WRITE)) {
        channel.force(true);
      }
      Files.move(pending, directory.resolve(filename),
          StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (Exception | Error failure) {
      try {
        Files.deleteIfExists(pending);
      } catch (Exception | Error cleanupFailure) {
        suppressCleanupFailure(failure, cleanupFailure);
      }
      throw failure;
    }
    report = candidate;
  }

  private static void suppressCleanupFailure(Throwable failure, Throwable cleanupFailure) {
    try {
      failure.addSuppressed(cleanupFailure);
    } catch (IllegalArgumentException selfSuppression) {
      // Throwable.addSuppressed rejects self-suppression. Keep the original failure.
    }
  }

  /** Source observation starts before provisioning, not before Gradle compilation. */
  static SourceIdentity captureSource(boolean marketData) throws Exception {
    final Path root = FlywayOwners.root();
    return new SourceIdentity(git(root, "rev-parse", "HEAD"),
        fingerprint(marketData), isWorktreeDirty(root), Instant.now());
  }

  record SourceIdentity(String revision, String fingerprint, boolean dirty, Instant capturedAt) {
    void requireUnchanged(SourceIdentity observed) {
      assertEquals(
          revision, observed.revision(), "Source revision changed during CDC verification");
      assertEquals(fingerprint, observed.fingerprint(),
          "Effective source inputs changed during CDC verification");
    }
  }

  private static String fingerprint(boolean marketData) throws Exception {
    final Path root = FlywayOwners.root();
    final var paths = new TreeSet<Path>();
    for (String name :
        List.of(
            "tools/dependency-tests/src",
            "tools/recovery-evidence-verifier/src/main",
            "tools/postgresql-bootstrap/src/main",
            "tools/postgresql-bootstrap/build.gradle.kts",
            "tools/postgresql-bootstrap/gradle.lockfile",
            "tools/postgresql-migration/src/main",
            "tools/postgresql-migration/build.gradle.kts",
            "tools/postgresql-migration/gradle.lockfile",
            "services/risk-service/src/main",
            "services/risk-service/build.gradle.kts",
            "services/risk-service/gradle.lockfile",
            "services/account-service/src/main",
            "services/account-service/build.gradle.kts",
            "services/account-service/gradle.lockfile",
            "shared-java/simplematch-config/src/main",
            "shared-java/simplematch-config/build.gradle.kts",
            "shared-java/simplematch-config/gradle.lockfile",
            "shared-java/simplematch-contracts/src/main",
            "shared-java/simplematch-contracts/build.gradle.kts",
            "shared-java/simplematch-contracts/gradle.lockfile",
            "shared-java/market-reference-contract/src/main",
            "shared-java/market-reference-contract/build.gradle.kts",
            "shared-java/market-reference-contract/gradle.lockfile",
            "proto",
            "build.gradle.kts",
            "settings.gradle.kts",
            "build-logic/src/main",
            "build-logic/build.gradle.kts",
            "build-logic/settings.gradle.kts",
            "build-logic/gradle.lockfile",
            "gradle/wrapper/gradle-wrapper.properties",
            "deploy/compose/risk-service-outbox-connector.json",
            "deploy/compose/account-service-outbox-connector.json",
            "tools/dependency-tests/build.gradle.kts",
            "tools/dependency-tests/gradle.lockfile",
            "tools/recovery-evidence-verifier/build.gradle.kts",
            "tools/recovery-evidence-verifier/gradle.lockfile",
            "gradle/libs.versions.toml")) {
      try (var files = Files.walk(root.resolve(name))) {
        files.filter(Files::isRegularFile).forEach(paths::add);
      }
    }
    for (CdcOwner owner : CdcOwner.values()) {
      for (String location :
          FlywayOwners.configurations().get(owner.service).get("flyway.locations").split(",", 0)) {
        try (var files = Files.walk(Path.of(location.replaceFirst("^filesystem:", "")))) {
          files.filter(Files::isRegularFile).forEach(paths::add);
        }
      }
    }
    if (marketData) {
      for (String name : List.of(
          "services/market-data-projection/src/main",
          "services/market-data-projection/build.gradle.kts",
          "services/market-data-projection/gradle.lockfile",
          "shared-java/simplematch-contracts/src/main",
          "proto",
          "deploy/compose/market-data-projection-outbox-connector.json")) {
        try (var files = Files.walk(root.resolve(name))) {
          files.filter(Files::isRegularFile).forEach(paths::add);
        }
      }
    }
    final var digest = MessageDigest.getInstance("SHA-256");
    for (Path path : paths) {
      digest.update(root.relativize(path).toString().getBytes(StandardCharsets.UTF_8));
      digest.update((byte) 0);
      digest.update(Files.readAllBytes(path));
      digest.update((byte) 0);
    }
    digest.update(System.getProperty("dependencyFlywayOwners").getBytes(StandardCharsets.UTF_8));
    return HexFormat.of().formatHex(digest.digest());
  }

  static boolean isWorktreeDirty(Path root) throws Exception {
    return !git(root, "status", "--porcelain").isEmpty();
  }

  private static String git(Path root, String... arguments) throws Exception {
    final var command = new ArrayList<>(List.of("git", "-C", root.toString()));
    command.addAll(List.of(arguments));
    // Let the OS drain large Git status output without a reader thread or pipe deadlock.
    final Path output = Files.createTempFile("cdc-git-", ".stdout");
    try {
      final Process process = new ProcessBuilder(command)
          .redirectError(ProcessBuilder.Redirect.DISCARD)
          .redirectOutput(output.toFile())
          .start();
      try {
        if (!process.waitFor(5, TimeUnit.SECONDS) || process.exitValue() != 0) {
          throw new IllegalStateException("Could not identify source checkout");
        }
        try (var stream = Files.newInputStream(output)) {
          return new String(stream.readNBytes(32768), StandardCharsets.UTF_8).strip();
        }
      } finally {
        if (process.isAlive()) {
          process.destroyForcibly().waitFor(2, TimeUnit.SECONDS);
        }
      }
    } finally {
      Files.deleteIfExists(output);
    }
  }
}
