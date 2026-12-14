package com.simplematch.tools.kubernetes;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Set;

/** Creates and deletes one disposable cluster through kind. */
final class KindEnvironment {
  private final KubernetesSettings settings;
  private final VerificationContext run;
  private final BoundedCommand commands;
  private final Path privateDirectory;
  private final Path kubeconfig;
  private final String cluster;
  private final String namespace;
  private boolean created;
  private boolean creationAttempted;
  private boolean prepared;
  private boolean privateDirectoryCreated;
  private KubernetesClient client;

  KindEnvironment(KubernetesSettings settings, VerificationContext run) {
    this.settings = settings;
    this.run = run;
    commands = settings.dockerContext().commands(settings.root());
    cluster = settings.mode().cluster(run.runId());
    namespace = KindMode.namespace(run.runId());
    privateDirectory = settings.coordination().resolve("run-" + run.runId());
    kubeconfig = privateDirectory.resolve("kubeconfig");
  }

  void prepare() throws Exception {
    Files.createDirectories(privateDirectory.getParent());
    Files.createDirectory(
        privateDirectory,
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
    privateDirectoryCreated = true;
    final String clusters =
        commands.run(List.of("kind", "get", "clusters"), "", Duration.ofSeconds(30)).checked();
    if (clusters.lines().noneMatch(cluster::equals)) {
      creationAttempted = true;
      commands
          .run(
              List.of(
                  "kind",
                  "create",
                  "cluster",
                  "--name",
                  cluster,
                  "--config",
                  settings.root().resolve("deploy/kind/simplematch-live.yaml").toString(),
                  "--kubeconfig",
                  kubeconfig.toString(),
                  "--wait",
                  "300s"),
              "",
              Duration.ofMinutes(8))
          .checked();
      // Failed or interrupted creation is never adopted or deleted on an ownership guess.
      created = true;
    } else {
      throw new IllegalStateException(
          "The disposable kind cluster already exists. The verifier cannot adopt it.");
    }
    Files.setPosixFilePermissions(kubeconfig, PosixFilePermissions.fromString("rw-------"));
    client = new KubernetesClient(settings.root(), kubeconfig, "kind-" + cluster, namespace);
    client
        .execute(
            "",
            Duration.ofMinutes(6),
            "wait",
            "--for=condition=Ready",
            "nodes",
            "--all",
            "--timeout=300s")
        .checked();
    prepared = true;
  }

  boolean prepared() {
    return prepared;
  }

  void cleanup() throws Exception {
    if (creationAttempted && !created) {
      final String remaining =
          commands.run(List.of("kind", "get", "clusters"), "", Duration.ofSeconds(30)).checked();
      if (remaining.lines().anyMatch(cluster::equals)) {
        throw new IllegalStateException(
            "Partial kind creation requires manual inspection: " + cluster);
      }
    }
    if (created) {
      commands.run(List.of("kind", "delete", "cluster", "--name", cluster,
          "--kubeconfig", kubeconfig.toString()), "", Duration.ofMinutes(4)).checked();
    }
    if (privateDirectoryCreated) {
      Files.deleteIfExists(kubeconfig);
      Files.delete(privateDirectory);
    }
  }

  Path temporaryImageArchive() throws IOException {
    final Path directory = run.evidence();
    final String fileSystem = Files.getFileStore(directory).type();
    if (Set.of("tmpfs", "ramfs").contains(fileSystem)) {
      throw new IllegalStateException("image archives require disk-backed evidence storage");
    }
    return Files.createTempFile(directory, "image-", ".tar");
  }

  KubernetesClient client() {
    return client;
  }

  String namespace() {
    return namespace;
  }

  String cluster() {
    return cluster;
  }

  List<String> nodeNames() throws Exception {
    if (!created) {
      throw new IllegalStateException("The disposable kind cluster is not owned by this run");
    }
    return commands.run(List.of("kind", "get", "nodes", "--name", cluster), "",
        Duration.ofSeconds(30)).checked().lines().toList();
  }

  void diagnoseSetup() throws Exception {
    if (!created) {
      Files.writeString(
          run.evidence().resolve("diagnostics-setup.txt"),
          "Cluster creation did not complete. Inspect any partial disposable cluster manually.\n");
      return;
    }
    for (String node : nodeNames()) {
      final var logs = commands.run(settings.dockerContext().command("logs", "--tail", "200", node),
          "", Duration.ofSeconds(15));
      Files.writeString(run.evidence().resolve("setup-node-" + node + ".log"),
          DiagnosticText.redact(logs.output() + logs.error()));
      logs.checked();
    }
  }
}
