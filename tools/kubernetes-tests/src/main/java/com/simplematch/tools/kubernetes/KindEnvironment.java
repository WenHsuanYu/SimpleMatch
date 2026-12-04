package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Owns one private kind client and explicit cluster-creation intent before any node mutation. */
final class KindEnvironment {
  private final KubernetesSettings settings;
  private final VerificationContext run;
  private final DockerIdentity docker;
  private final BoundedCommand commands;
  private final Path privateDirectory;
  private final Path kubeconfig;
  private final String cluster;
  private final String namespace;
  private boolean created;
  private boolean prepared;
  private String clusterUid = "";
  private KubernetesClient client;
  private List<JsonNode> nodes = List.of();

  KindEnvironment(KubernetesSettings settings, VerificationContext run, DockerIdentity docker) {
    this.settings = settings;
    this.run = run;
    this.docker = docker;
    commands = settings.dockerContext().commands(settings.root());
    cluster = settings.mode().cluster(run.runId());
    namespace = KindMode.namespace(run.runId());
    privateDirectory = settings.coordination().resolve("run-" + run.runId());
    kubeconfig = privateDirectory.resolve("kubeconfig");
  }

  void prepare() throws Exception {
    Files.createDirectory(
        privateDirectory,
        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
    final String clusters =
        commands.run(List.of("kind", "get", "clusters"), "", Duration.ofSeconds(30)).checked();
    if (clusters.lines().noneMatch(cluster::equals)) {
      final var yaml = new ObjectMapper(new YAMLFactory());
      final ObjectNode config =
          (ObjectNode)
              yaml.readTree(settings.root().resolve("deploy/kind/simplematch-live.yaml").toFile());
      config.put("name", cluster);
      final Path configuration = privateDirectory.resolve("kind.json");
      Files.writeString(configuration, new ObjectMapper().writeValueAsString(config));
      try (var anchor = DockerEventAnchor.create(commands, docker, run.runId())) {
        commands
            .run(
                List.of(
                    "kind",
                    "create",
                    "cluster",
                    "--retain",
                    "--name",
                    cluster,
                    "--config",
                    configuration.toString(),
                    "--kubeconfig",
                    kubeconfig.toString(),
                    "--wait",
                    "300s"),
                "",
                Duration.ofMinutes(8))
            .checked();
        // Failed or interrupted creation is never adopted or deleted on an ownership guess.
        created = true;
        docker.requireCurrent(commands);
        final var createdNodes =
            OwnedKindCluster.inspect(commands, settings.dockerContext(), cluster);
        OwnedKindCluster.requireCreatedByDocker(
            commands,
            settings.dockerContext(),
            createdNodes,
            cluster,
            anchor.since(),
            java.time.Instant.now(),
            anchor.name());
        docker.requireCurrent(commands);
        nodes = List.copyOf(createdNodes);
      }
    } else {
      throw new IllegalStateException(
          "The disposable kind cluster already exists. The verifier cannot adopt it.");
    }
    Files.setPosixFilePermissions(kubeconfig, PosixFilePermissions.fromString("rw-------"));
    final var observedNodes = OwnedKindCluster.inspect(commands, settings.dockerContext(), cluster);
    OwnedKindCluster.requireSameNodes(nodes, observedNodes, cluster);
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
    KindTopology.validate(client, nodes, cluster);
    KindHealth.requireStable(client, run.evidence(), "initial");
    clusterUid =
        client
            .read("get", "namespace", "kube-system", "-o", "json")
            .path("metadata")
            .path("uid")
            .asText();
    if (clusterUid.isBlank()) {
      throw new IllegalStateException("Cannot establish the disposable cluster API identity");
    }
    final var finalNodes = OwnedKindCluster.inspect(commands, settings.dockerContext(), cluster);
    docker.requireCurrent(commands);
    OwnedKindCluster.requireSameNodes(nodes, finalNodes, cluster);
    prepared = true;
  }

  KubernetesOwnership ownership(String namespaceUid) {
    if (!created || !prepared || nodes.size() != 4) {
      throw new IllegalStateException("Only a prepared disposable run has runtime ownership");
    }
    return new KubernetesOwnership(
        run.runId(), docker, state(), namespace, namespaceUid, KindMode.DISPOSABLE, kubeconfig);
  }

  KubernetesOwnership.Cluster state() {
    return new KubernetesOwnership.Cluster(
        cluster,
        clusterUid,
        created,
        prepared,
        nodes.stream().map(node -> node.path("Id").asText()).toList(),
        OwnedKindCluster.volumes(nodes));
  }

  Optional<OwnedKindCluster> cleanupTarget() {
    if (!created) {
      return Optional.empty();
    }
    if (!prepared || clusterUid.isBlank()) {
      throw new IllegalStateException(
          "Kind API ownership was not established; manual cleanup " + "is required for " + cluster);
    }
    if (nodes.size() != 4) {
      throw new IllegalStateException(
          "Kind creation did not yield four proven node IDs; "
              + "manual cleanup is required for "
              + cluster);
    }
    return Optional.of(new OwnedKindCluster(commands, docker, state(), kubeconfig, run.runId()));
  }

  void releasePrivateFiles() throws IOException {
    if (!created || nodes.size() != 4) {
      throw new IllegalStateException("Private kind files require proven cluster teardown");
    }
    Files.deleteIfExists(kubeconfig);
    Files.deleteIfExists(privateDirectory.resolve("kind.json"));
    Files.delete(privateDirectory);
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

  Path kubeconfig() {
    return kubeconfig;
  }

  void diagnoseSetup() throws Exception {
    if (!created) {
      Files.writeString(
          run.evidence().resolve("diagnostics-setup.txt"),
          "Cluster creation did not complete. Inspect any partial disposable cluster manually.\n");
      return;
    }
    if (nodes.size() != 4) {
      Files.writeString(
          run.evidence().resolve("diagnostics-setup.txt"),
          "Docker node ownership was not proven. Inspect the disposable cluster manually.\n");
      return;
    }
    final var current = OwnedKindCluster.inspect(commands, settings.dockerContext(), cluster);
    final var expectedIds =
        nodes.stream()
            .map(node -> node.path("Id").asText())
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
    Exception first = null;
    for (var node : current) {
      try {
        if (!OwnedKindCluster.matchesOriginalNode(node, cluster, expectedIds)) {
          throw new IllegalStateException("setup diagnostic node identity differs from owned run");
        }
        final String id = node.path("Id").asText();
        final var logs =
            commands.run(
                settings.dockerContext().command("logs", "--tail", "200", id),
                "",
                Duration.ofSeconds(15));
        Files.writeString(
            run.evidence().resolve("setup-node-" + id + ".log"),
            DiagnosticText.redact(logs.output() + logs.error()));
        logs.checked();
      } catch (Exception failure) {
        if (first == null) {
          first = failure;
        } else {
          first.addSuppressed(failure);
        }
      }
    }
    if (first != null) {
      throw first;
    }
  }
}
