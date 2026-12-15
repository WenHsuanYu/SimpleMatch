package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/** Loads the declarative Kubernetes scenario without changing its runtime policy. */
record KubernetesProfile(List<JsonNode> documents) {
  KubernetesProfile {
    documents = List.copyOf(documents);
  }

  static KubernetesProfile restingBuy(Path root, BoundedCommand commands) throws Exception {
    return new KubernetesProfile(renderDocuments(root, commands, "resting-buy"));
  }

  static KubernetesProfile core(Path root, BoundedCommand commands) throws Exception {
    return new KubernetesProfile(renderDocuments(root, commands, "local"));
  }

  static KubernetesProfile selected(KubernetesSettings settings, BoundedCommand commands)
      throws Exception {
    if (!"resting-buy".equals(settings.scenario())) {
      return render(settings.root(), commands);
    }
    return settings.telemetry()
        ? restingBuy(settings.root(), commands) : core(settings.root(), commands);
  }

  static KubernetesProfile render(Path root, BoundedCommand commands) throws Exception {
    return new KubernetesProfile(renderDocuments(root, commands, "risk-command"));
  }

  static List<JsonNode> renderDocuments(
      Path root, BoundedCommand commands, String overlay) throws Exception {
    final String rendered = commands.run(List.of("kubectl", "kustomize",
        "--load-restrictor", "LoadRestrictionsNone",
        root.resolve("deploy/k8s/overlays").resolve(overlay).toString()),
        "", Duration.ofMinutes(1))
        .checked();
    return parse(rendered);
  }

  static List<JsonNode> parse(String rendered) throws Exception {
    final var yaml = new ObjectMapper(new YAMLFactory());
    final var documents = new ArrayList<JsonNode>();
    try (var parser = yaml.getFactory().createParser(rendered)) {
      while (parser.nextToken() != null) {
        documents.add(yaml.readTree(parser));
      }
    }
    return List.copyOf(documents);
  }

  Set<String> javaServices() {
    return documents.stream().filter(document ->
        Set.of("Deployment", "StatefulSet").contains(document.path("kind").asText()))
        .map(document -> document.path("metadata").path("name").asText())
        .filter(Set.of("account-service", "risk-service",
            "persistence", "quickfix-gateway", "unified-market-data", "query-service")::contains)
        .collect(java.util.stream.Collectors.toUnmodifiableSet());
  }

  boolean runsMatching() {
    return documents.stream().anyMatch(document ->
        "StatefulSet".equals(document.path("kind").asText())
            && "matching".equals(document.path("metadata").path("name").asText()));
  }

  /** Keeps schema initialization ahead of service startup for every selected database owner. */
  List<String> migrationJobs() {
    final var services = javaServices();
    return List.of("account-service", "risk-service", "persistence", "quickfix-gateway",
        "unified-market-data", "query-service")
        .stream().filter(services::contains).map(service -> service + "-flyway").toList();
  }

  Set<String> requiredPlatformImages() {
    final var images = new TreeSet<String>();
    for (var document : documents) {
      if (isObservabilityDeployment(document)) {
        continue;
      }
      for (String group : List.of("containers", "initContainers")) {
        for (var container : document.path("spec").path("template").path("spec").path(group)) {
          final String image = container.path("image").asText();
          if (!image.startsWith("simplematch/") && !image.startsWith("simplematch-")
              && !image.equals("quickfix-gateway:local")) {
            images.add(image);
          }
        }
      }
    }
    return Set.copyOf(images);
  }

  /** Optional diagnostics belong to the same trading deployment, not the Risk-only scenario. */
  List<String> observabilityDeployments() {
    return documents.stream().filter(KubernetesProfile::isObservabilityDeployment)
        .map(document -> document.at("/metadata/name").asText()).toList();
  }

  private static boolean isObservabilityDeployment(JsonNode document) {
    return "Deployment".equals(document.path("kind").asText())
        && "observability".equals(
            document.at("/spec/template/metadata/labels/app.kubernetes.io~1component").asText());
  }
}
