package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Validates canonical inputs and ownership prerequisites before deployment. */
record KubernetesPrerequisites(DockerIdentity docker, KubernetesInput input,
    KubernetesProfile profile, String scenario, String sourceFingerprint,
    String verificationFingerprint, Optional<LocalMemoryBudget.Plan> memoryPlan) {
  static KubernetesPrerequisites observe(KubernetesSettings settings) throws Exception {
    requireLocalMode(settings.topologyProfile(), settings.mode());
    if (Files.exists(settings.evidence(), LinkOption.NOFOLLOW_LINKS)) {
      throw new IllegalArgumentException(
          "The evidence path already exists. Select an unused evidence path.");
    }
    final var commands = settings.dockerContext().commands(settings.root());
    final var json = new ObjectMapper();
    final var info = json.readTree(commands.run(
        settings.dockerContext().command("info", "--format", "{{json .}}"), "",
        Duration.ofSeconds(30)).checked());
    final var input = KubernetesInput.load(
        settings.delivery(), settings.day(), settings.topologyProfile());
    final var profile = "resting-buy".equals(settings.scenario())
        ? KubernetesProfile.restingBuy(settings.root(), commands)
        : KubernetesProfile.render(settings.root(), commands);
    requireSelectedTopology(profile.documents(), settings.topologyProfile());
    RiskCommandDeployment.requireSourceIdentityAndCredentials(profile);
    final Optional<LocalMemoryBudget.Plan> memoryPlan;
    if (settings.topologyProfile() == MatchingTopologyProfile.LOCAL_5_400) {
      final var yaml = new ObjectMapper(new YAMLFactory());
      final var helpers = List.of(
          yaml.readTree(settings.root().resolve(
              "deploy/k8s/verification/matching-open-barrier-job.yaml").toFile()),
          yaml.readTree(settings.root().resolve(
              "deploy/k8s/verification/risk-matching-e2e-verifier-job.yaml").toFile()),
          yaml.readTree(settings.root().resolve(
              "deploy/k8s/verification/matching-event-observer-pod.yaml").toFile()),
          yaml.readTree(settings.root().resolve(
              "deploy/k8s/verification/critical-consumer-kafka-observer-pod.yaml").toFile()),
          KubernetesDocuments.imageProbe("image-probe-planned", "planned-node",
              "planned-cnb-java-image", List.of("/cnb/lifecycle/launcher", "--", "java",
                  "-version")),
          pausedAccountPublisherJob("query-paused-account-events-v2"),
          pausedAccountPublisherJob("query-paused-account-events-v3"));
      memoryPlan = Optional.of(LocalMemoryBudget.plan(profile.documents(), helpers));
    } else {
      memoryPlan = Optional.empty();
    }
    requireTools(commands);
    requireSharedDirectory(settings);
    KindTopology.preflight(settings, commands);
    if (!"desktop-linux".equals(settings.dockerContext().name())) {
      checkFilesystem(commands, info);
    }
    return new KubernetesPrerequisites(
        new DockerIdentity(settings.dockerContext(), info.path("ID").asText()), input, profile,
        settings.scenario(), KubernetesSource.fingerprint(settings.root(), commands),
        KubernetesSource.verificationFingerprint(settings.root(), commands), memoryPlan);
  }

  String daemonId() {
    return docker.daemonId();
  }

  static void requireLocalMode(MatchingTopologyProfile selected, KindMode mode) {
    if (selected == MatchingTopologyProfile.LOCAL_5_400 && mode != KindMode.DISPOSABLE) {
      throw new IllegalStateException(
          "Local 5/400 verification requires an owned disposable cluster");
    }
  }

  /**
   * The exact bounded Job skeleton shared by Local planning and R19 publication.
   * 128Mi requested / 512Mi limited is provisional pending measured JVM calibration.
   */
  static ObjectNode pausedAccountPublisherJob(String name) {
    final var container = Map.of("name", name, "resources", Map.of(
        "requests", Map.of("memory", "128Mi"), "limits", Map.of("memory", "512Mi")));
    final var pod = Map.of("metadata", Map.of("labels", Map.of(
        "app.kubernetes.io/name", name, "app.kubernetes.io/part-of", "simplematch")),
        "spec", Map.of("restartPolicy", "Never", "automountServiceAccountToken", false,
            "activeDeadlineSeconds", 90,
            "nodeSelector", Map.of("simplematch.io/node-pool", "local-resilience"),
            "containers", List.of(container)));
    return new ObjectMapper().valueToTree(Map.of("apiVersion", "batch/v1", "kind", "Job",
        "metadata", Map.of("name", name),
        "spec", Map.of("backoffLimit", 0, "activeDeadlineSeconds", 90, "template", pod)));
  }

  static void requireSelectedTopology(List<JsonNode> documents,
      MatchingTopologyProfile selected) throws Exception {
    final var platforms = documents.stream().filter(document ->
        "ConfigMap".equals(document.path("kind").asText())
            && "simplematch-platform-config".equals(document.at("/metadata/name").asText()))
        .toList();
    if (platforms.size() != 1) {
      throw new IllegalStateException("Expected exactly one rendered platform topology config");
    }
    requirePlatformProfile(platforms.getFirst(), selected);
    final var matching = documents.stream().filter(document ->
        "StatefulSet".equals(document.path("kind").asText())
            && "matching".equals(document.at("/metadata/name").asText())).toList();
    if (matching.size() > 1) {
      throw new IllegalStateException("Duplicate rendered Matching StatefulSet");
    }
    if (!matching.isEmpty()) {
      requireMatchingProfile(matching.getFirst(), selected);
    }
  }

  private static void requirePlatformProfile(JsonNode document, MatchingTopologyProfile selected)
      throws Exception {
    final var yaml = new ObjectMapper(new YAMLFactory());
    final var config = yaml.readTree(document.at("/data/application.yaml").asText());
    final String declared = config.at("/simplematch/matching/topology-profile").asText();
    if (!selected.name().equals(declared)) {
      throw new IllegalStateException("Selected topology differs from rendered platform config: "
          + selected + " vs " + declared);
    }
  }

  private static void requireMatchingProfile(JsonNode document, MatchingTopologyProfile selected) {
    final int expected = selected == MatchingTopologyProfile.LOCAL_5_400 ? 5 : 15;
    if (document.at("/spec/replicas").asInt(-1) != expected) {
      throw new IllegalStateException(
          "Matching replica count disagrees with selected topology");
    }
    final boolean matched = java.util.stream.StreamSupport.stream(
        document.at("/spec/template/spec/containers").spliterator(), false)
        .filter(container -> "matching".equals(container.path("name").asText()))
        .flatMap(container -> java.util.stream.StreamSupport.stream(
            container.path("env").spliterator(), false))
        .anyMatch(env -> "MATCHING_TOPOLOGY_PROFILE".equals(env.path("name").asText())
            && selected.name().equals(env.path("value").asText()));
    if (!matched) {
      throw new IllegalStateException(
          "Matching runtime profile differs from selected topology");
    }
  }

  private static void checkFilesystem(BoundedCommand commands, JsonNode info) throws Exception {
    final String filesystem = commands.run(List.of("findmnt", "-T",
        info.path("DockerRootDir").asText(), "-no", "FSTYPE"), "", Duration.ofSeconds(10))
        .checked().trim();
    if (!java.util.Set.of("ext4", "xfs", "btrfs", "zfs").contains(filesystem)) {
      throw new IllegalStateException("Docker requires a supported Linux filesystem");
    }
  }

  private static void requireTools(BoundedCommand commands) throws Exception {
    for (var command : List.of(List.of("kind", "version"), List.of("tar", "--version"),
        List.of("kubectl", "version", "--client", "-o", "json"), List.of("jq", "--version"),
        List.of("timeout", "--version"))) {
      commands.run(command, "", Duration.ofSeconds(10)).checked();
    }
  }

  private static void requireSharedDirectory(KubernetesSettings settings) throws Exception {
    if (!"desktop-linux".equals(settings.dockerContext().name())) {
      return;
    }
    final var file = java.nio.file.Path.of(System.getProperty("user.home"), ".docker", "desktop",
        "settings-store.json");
    final var directories = new ObjectMapper().readTree(file.toFile())
        .path("FilesharingDirectories");
    final boolean shared = java.util.stream.StreamSupport.stream(directories.spliterator(), false)
        .map(value -> java.nio.file.Path.of(value.asText()).toAbsolutePath().normalize())
        .anyMatch(settings.coordination()::startsWith);
    if (!shared) {
      throw new IllegalStateException("Docker Desktop must share " + settings.coordination()
          + ". Add that directory in Resources > File sharing. Apply the change before S3");
    }
  }

}
