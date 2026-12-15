package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Delegates selected image acquisition to Docker, kind and the node runtime. */
final class KubernetesImages {
  private static final String ARTIFACT_PLACEHOLDER =
      "simplematch-market-reference-data@sha256:" + "a".repeat(64);
  private final BoundedCommand commands;
  private final DockerContext context;
  private final List<String> references;
  private final Set<String> bootImages;
  private final Map<String, String> replacements;
  private final String matchingDigest;

  static List<String> hostPullReferences(KubernetesProfile profile) {
    return profile.requiredPlatformImages().stream()
        .filter(image -> !requiresNodePull(image)).sorted().toList();
  }

  private KubernetesImages(BoundedCommand commands, DockerContext context,
      List<String> references, Set<String> bootImages, Map<String, String> replacements,
      String matchingDigest) {
    this.commands = commands;
    this.context = context;
    this.references = List.copyOf(references);
    this.bootImages = Set.copyOf(bootImages);
    this.replacements = Map.copyOf(replacements);
    this.matchingDigest = matchingDigest;
  }

  static KubernetesImages observe(KubernetesSettings settings, KubernetesProfile profile)
      throws Exception {
    final var commands = settings.dockerContext().commands(settings.root());
    final var replacements = replacements(settings.tag(), profile);
    final var references = java.util.stream.Stream.concat(
        replacements.values().stream(), profile.requiredPlatformImages().stream())
        .distinct().sorted().toList();
    final var bootImages = profile.javaServices().stream()
        .filter(service -> !"unified-market-data".equals(service))
        .map(service -> replacements.get("simplematch/" + service + ":local"))
        .collect(java.util.stream.Collectors.toUnmodifiableSet());
    // The digest is part of the Matching session and Open Barrier protocol.
    final String matchingDigest = commands.run(settings.dockerContext().command(
        "image", "inspect", "--format", "{{.Id}}", "simplematch-matching:" + settings.tag()),
        "", Duration.ofSeconds(30)).checked().trim();
    if (!matchingDigest.matches("sha256:[0-9a-f]{64}")) {
      throw new IllegalStateException("Matching image digest is missing or malformed");
    }
    return new KubernetesImages(commands, settings.dockerContext(), references,
        bootImages, replacements, matchingDigest);
  }

  void load(KindEnvironment kind, VerificationContext run, List<String> workers)
      throws Exception {
    final var selected = new ArrayList<>(references);
    final String helper = pullHelper(kind);
    if (!selected.contains(helper)) {
      selected.add(helper);
    }
    importImages(kind, run, workers, selected);
  }

  private String pullHelper(KindEnvironment kind) throws Exception {
    final var config = kind.client().read("get", "configmap", "local-path-config",
        "-n", "local-path-storage", "-o", "json");
    final var helper = new ObjectMapper(new YAMLFactory()).readTree(
        config.path("data").path("helperPod.yaml").asText());
    final String reference = helper.path("spec").path("containers").get(0).path("image").asText();
    if (!requiresNodePull(reference)) {
      commands.run(context.command("pull", "--platform", "linux/amd64", reference), "",
          Duration.ofMinutes(5)).checked();
    }
    return reference;
  }

  static List<String> workerNodes(KubernetesClient client, List<String> nativeNodes)
      throws Exception {
    final var nodes = client.read("get", "nodes", "-o", "json").required("items");
    final var workers = new ArrayList<String>();
    final var slots = new HashSet<String>();
    final var apiNames = new HashSet<String>();
    int controls = 0;
    for (var node : nodes) {
      final String name = node.path("metadata").path("name").asText();
      if (name.isBlank() || !apiNames.add(name)) {
        throw new IllegalStateException("Kubernetes node names must be unique and nonblank");
      }
      final var labels = node.path("metadata").path("labels");
      final String pool = labels.path("simplematch.io/node-pool").asText();
      if ("local-resilience".equals(pool)
          && !labels.has("node-role.kubernetes.io/control-plane")) {
        workers.add(name);
        slots.add(labels.path("simplematch.io/worker-slot").asText());
      } else if ("control-plane".equals(pool)
          && labels.has("node-role.kubernetes.io/control-plane")) {
        controls++;
      }
    }
    if (nodes.size() != 4 || controls != 1 || workers.size() != 3
        || !slots.equals(Set.of("0", "1", "2"))) {
      throw new IllegalStateException("Local topology requires one control plane and three slots");
    }
    if (nativeNodes.size() != 4 || !apiNames.equals(Set.copyOf(nativeNodes))) {
      throw new IllegalStateException("Kubernetes node names do not match the owned kind cluster");
    }
    return workers.stream().sorted().toList();
  }

  private void importImages(KindEnvironment kind, VerificationContext run, List<String> workers,
      List<String> selected) throws Exception {
    for (var batch : importBatches(selected, kind.ownsCluster() ? Set.of() : bootImages)) {
      final String image = batch.getFirst();
      // A digest-only Docker archive can lose the repository name. Let CRI pull
      // the exact pinned registry reference instead of importing an anonymous alias.
      if (requiresNodePull(image)) {
        for (String node : workers) {
          final var pulled = commands.run(context.command("exec", node, "crictl", "pull", image),
              "", Duration.ofMinutes(3));
          recordAcquisition(run, image, node, pulled);
          pulled.checked();
        }
        continue;
      }
      final var archive = kind.temporaryImageArchive();
      try {
        final var save = new ArrayList<>(context.command("image", "save", "--platform",
            "linux/amd64", "--output", archive.toString()));
        save.addAll(batch);
        commands.run(save, "", Duration.ofMinutes(2)).checked();
        for (String node : workers) {
          // kind loads all nodes by default. Select one worker to bound import memory.
          final var imported = commands.run(List.of("kind", "load", "image-archive",
              archive.toString(), "--name", kind.cluster(), "--nodes", node), "",
              Duration.ofMinutes(3));
          recordAcquisition(run, String.join(",", batch), node, imported);
          imported.checked();
        }
      } finally {
        Files.deleteIfExists(archive);
      }
    }
  }

  static List<List<String>> importBatches(List<String> selected, Set<String> bootImages) {
    final var batches = new ArrayList<List<String>>();
    final var bootBatch = selected.stream().filter(bootImages::contains).toList();
    for (String image : selected) {
      if (!bootImages.contains(image)) {
        batches.add(List.of(image));
      }
    }
    // One native archive shares common CNB layers without trusting mutable-tag cache hits.
    if (!bootBatch.isEmpty()) {
      batches.add(bootBatch);
    }
    return List.copyOf(batches);
  }

  private static boolean requiresNodePull(String image) {
    return image.contains("@sha256:");
  }

  private static void recordAcquisition(VerificationContext run, String image, String node,
      BoundedCommand.Result result) throws Exception {
    Files.writeString(run.evidence().resolve("image-import.log"),
        "image=" + image + " node=" + node + "\n"
            + DiagnosticText.redact(result.output() + result.error()),
        java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
  }

  String matchingDigest() {
    return matchingDigest;
  }

  Map<String, String> replacements() {
    return replacements;
  }

  private static Map<String, String> replacements(String tag, KubernetesProfile profile) {
    final var result = new LinkedHashMap<String, String>();
    result.put(ARTIFACT_PLACEHOLDER, artifactImage(tag));
    for (String repository : List.of(
        "simplematch/flyway-runner", "simplematch/risk-matching-e2e-verifier",
        "simplematch/kafka-fixture-publisher")) {
      result.put(repository + ":local", repository + ":" + tag);
    }
    final var javaServices = profile.javaServices();
    for (String service : javaServices) {
      result.put("simplematch/" + service + ":local", "simplematch/" + service + ":" + tag);
    }
    if (javaServices.contains("quickfix-gateway")) {
      result.put("quickfix-gateway:local", "simplematch/quickfix-gateway:" + tag);
    }
    if (profile.runsMatching()) {
      result.put("simplematch-matching:local", "simplematch-matching:" + tag);
    }
    return result;
  }

  static String artifactImage(String tag) {
    return "simplematch-market-reference-data:" + tag;
  }
}
