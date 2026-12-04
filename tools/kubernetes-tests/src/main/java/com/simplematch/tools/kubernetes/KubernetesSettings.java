package com.simplematch.tools.kubernetes;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Path;
import java.time.LocalDate;

/**
 * Explicit inputs for one fresh Kubernetes scenario.
 * Historical artifacts keep their original trading day.
 */
record KubernetesSettings(Path root, Path evidence, Path coordination, LocalDate day,
    Path delivery, String tag, KindMode mode, DockerContext dockerContext,
    String scenario, MatchingTopologyProfile topologyProfile) {
  static Path coordinationDirectory() {
    return Path.of("/tmp/simplematch-kubernetes-coordination");
  }

  static KubernetesSettings selected() {
    if (System.getProperty("kubernetesRetain") != null) {
      throw new IllegalArgumentException(
          "kubernetesRetain was retired: Local runs always clean up");
    }
    final Path root = Path.of(System.getProperty("verificationRepoRoot")).toAbsolutePath();
    final String day = System.getProperty("kubernetesTradingDay", "2026-08-17");
    final String evidence = System.getProperty("kubernetesEvidence");
    if (evidence == null || evidence.isBlank()) {
      throw new IllegalArgumentException("kubernetesEvidence must name a new evidence directory");
    }
    final String tag = System.getProperty("kubernetesImageTag", "local");
    if (!tag.matches("[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,100}")) {
      throw new IllegalArgumentException("invalid Kubernetes image tag");
    }
    final String scenario = System.getProperty("kubernetesScenario", "risk-command");
    if (!java.util.Set.of("risk-command", "resting-buy").contains(scenario)) {
      throw new IllegalArgumentException("unsupported Kubernetes scenario: " + scenario);
    }
    // This entry renders the five-owner Local overlay. The Standard profile remains
    // explicitly available for independent non-Local contracts.
    final var topologyProfile = MatchingTopologyProfile.valueOf(
        System.getProperty("kubernetesTopologyProfile", "LOCAL_5_400"));
    final KindMode mode = KindMode.parse(System.getProperty("kubernetesMode", "disposable"));
    final String approvedDelivery = approvedDelivery(topologyProfile, day);
    return new KubernetesSettings(root, root.resolve(evidence).normalize(),
        coordinationDirectory(),
        LocalDate.parse(day), root.resolve(System.getProperty("kubernetesDeliveryManifest",
            approvedDelivery)), tag, mode,
        new DockerContext(System.getProperty("kubernetesDockerContext", "default")),
        scenario, topologyProfile);
  }

  private static String approvedDelivery(MatchingTopologyProfile profile, String day) {
    return profile == MatchingTopologyProfile.LOCAL_5_400
        ? "config/market-reference/approved/local/" + day + "/delivery/manifest.yaml"
        : "tools/market-reference-builder/config/market-reference/approved/"
            + day + "/delivery/manifest.yaml";
  }
}
