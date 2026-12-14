package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.util.List;

/** Validates canonical inputs and ownership prerequisites before deployment. */
record KubernetesPrerequisites(KubernetesInput input, KubernetesProfile profile) {
  static KubernetesPrerequisites observe(KubernetesSettings settings) throws Exception {
    if (Files.exists(settings.evidence(), LinkOption.NOFOLLOW_LINKS)) {
      throw new IllegalArgumentException(
          "The evidence path already exists. Select an unused evidence path.");
    }
    final var commands = settings.dockerContext().commands(settings.root());
    final var input = KubernetesInput.load(
        settings.delivery(), settings.day(), settings.topologyProfile());
    final var profile = "resting-buy".equals(settings.scenario())
        ? KubernetesProfile.restingBuy(settings.root(), commands)
        : KubernetesProfile.render(settings.root(), commands);
    requireSelectedTopology(profile.documents(), settings.topologyProfile());
    RiskCommandDeployment.requireSourceIdentityAndCredentials(profile);
    return new KubernetesPrerequisites(input, profile);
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
    final int expected = selected.partitionCount();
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

}
