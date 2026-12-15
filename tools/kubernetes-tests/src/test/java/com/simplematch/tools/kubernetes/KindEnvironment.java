package com.simplematch.tools.kubernetes;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Set;

/** Uses the authorized Local cluster; the existing Hosted run owns its own cluster. */
final class KindEnvironment {
  private static final String LOCAL_CLUSTER = "simplematch-local";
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
    cluster = hosted() ? "simplematch-ci-" + run.runId().substring(0, 12) : LOCAL_CLUSTER;
    namespace = "simplematch-run-" + run.runId().substring(0, 12);
    privateDirectory = settings.coordination().resolve("run-" + run.runId());
    kubeconfig = hosted() ? privateDirectory.resolve("kubeconfig") : localKubeconfig();
  }

  void prepare() throws Exception {
    if (hosted()) {
      Files.createDirectories(privateDirectory.getParent());
      Files.createDirectory(
          privateDirectory,
          PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
      privateDirectoryCreated = true;
      createCluster();
      Files.setPosixFilePermissions(kubeconfig, PosixFilePermissions.fromString("rw-------"));
    } else {
      settings.dockerContext().requireLocalSocket(settings.root());
    }
    client = new KubernetesClient(settings.root(), kubeconfig, "kind-" + cluster, namespace);
    if (!created) {
      requireLocalEndpoint(settings, client);
    }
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

  private void createCluster() throws Exception {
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
                settings.root().resolve("deploy/kind/local-four-node.yaml").toString(),
                "--kubeconfig",
                kubeconfig.toString(),
                "--wait",
                "300s"),
            "",
            Duration.ofMinutes(8))
        .checked();
    // Failed or interrupted creation is never adopted or deleted on an ownership guess.
    created = true;
  }

  private static boolean hosted() {
    return "true".equals(System.getenv("GITHUB_ACTIONS"));
  }

  private static Path localKubeconfig() {
    return Path.of(System.getProperty("user.home"), ".kube", LOCAL_CLUSTER);
  }

  private static void requireLocalEndpoint(KubernetesSettings settings, KubernetesClient client)
      throws Exception {
    final var commands = settings.dockerContext().commands(settings.root());
    final String port = commands.run(settings.dockerContext().command(
        "port", LOCAL_CLUSTER + "-control-plane", "6443/tcp"), "",
        Duration.ofSeconds(30)).checked().strip();
    final String server = client.run("", "config", "view", "--minify",
        "-o", "jsonpath={.clusters[0].cluster.server}").strip();
    if (!port.matches("127\\.0\\.0\\.1:[0-9]+") || !server.equals("https://" + port)) {
      throw new IllegalStateException("Local kubeconfig does not select the Kind API endpoint");
    }
  }

  private static void deletePrivateKubeconfig(Path config) throws IOException {
    Files.deleteIfExists(config);
    Files.delete(config.getParent());
  }

  boolean prepared() {
    return prepared;
  }

  boolean ownsCluster() {
    return created;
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
      deletePrivateKubeconfig(kubeconfig);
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
    if (!created && !prepared) {
      throw new IllegalStateException("The selected kind cluster is not established");
    }
    return commands.run(List.of("kind", "get", "nodes", "--name", cluster), "",
        Duration.ofSeconds(30)).checked().lines().toList();
  }

  void diagnoseSetup() throws Exception {
    if (!created) {
      Files.writeString(
          run.evidence().resolve("diagnostics-setup.txt"),
          "Cluster preparation did not complete. Inspect the selected environment manually.\n");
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
