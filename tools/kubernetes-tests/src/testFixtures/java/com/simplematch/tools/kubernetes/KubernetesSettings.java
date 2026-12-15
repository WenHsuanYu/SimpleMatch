package com.simplematch.tools.kubernetes;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Path;
import java.time.LocalDate;

/**
 * Explicit inputs for one fresh Kubernetes scenario.
 * Historical artifacts keep their original trading day.
 */
record KubernetesSettings(Path root, Path evidence, Path coordination, LocalDate day,
    Path delivery, String tag, DockerContext dockerContext,
    String scenario, MatchingTopologyProfile topologyProfile, boolean telemetry) {
  static Path coordinationDirectory() {
    return Path.of("/tmp/simplematch-kubernetes-coordination");
  }

  static KubernetesSettings selected() {
    if (System.getProperty("kubernetesRetain") != null) {
      throw new IllegalArgumentException(
          "kubernetesRetain was retired: Local runs always clean up scenario resources");
    }
    final Path root = Path.of(System.getProperty("verificationRepoRoot")).toAbsolutePath();
    final String day = System.getProperty("kubernetesTradingDay", "2026-08-17");
    final String evidence = System.getProperty("kubernetesEvidence");
    if (evidence == null || evidence.isBlank()) {
      throw new IllegalArgumentException("kubernetesEvidence must name a new evidence directory");
    }
    final String tag = System.getProperty("kubernetesImageTag", "verification-local");
    if (!"verification-local".equals(tag)) {
      throw new IllegalArgumentException(
          "Local verification uses only the verification-local image tag");
    }
    final String scenario = System.getProperty("kubernetesScenario", "risk-command");
    if (!java.util.Set.of("risk-command", "resting-buy").contains(scenario)) {
      throw new IllegalArgumentException("unsupported Kubernetes scenario: " + scenario);
    }
    final boolean telemetry = switch (System.getProperty("kubernetesTelemetry", "false")) {
      case "true" -> true;
      case "false" -> false;
      default -> throw new IllegalArgumentException("kubernetesTelemetry must be true or false");
    };
    if (telemetry && !"resting-buy".equals(scenario)) {
      throw new IllegalArgumentException("Kubernetes telemetry requires complete resting-buy");
    }
    // The current runtime has exactly one supported five-owner Local topology.
    final var topologyProfile = MatchingTopologyProfile.valueOf(
        System.getProperty("kubernetesTopologyProfile", "LOCAL_5_400"));
    final String approvedDelivery = "config/market-reference/approved/local/" + day
        + "/market_reference.json";
    return new KubernetesSettings(root, root.resolve(evidence).normalize(),
        coordinationDirectory(),
        LocalDate.parse(day), root.resolve(System.getProperty("kubernetesDeliveryManifest",
            approvedDelivery)), tag,
        new DockerContext(System.getProperty("kubernetesDockerContext", "default")),
        scenario, topologyProfile, telemetry);
  }

}
