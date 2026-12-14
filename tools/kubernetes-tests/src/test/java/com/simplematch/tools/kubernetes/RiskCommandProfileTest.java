package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

class RiskCommandProfileTest {
  private static final Set<String> REQUIRED_RESOURCES = Set.of(
      "ConfigMap/account-service-config", "ConfigMap/kafka-kraft-config",
      "ConfigMap/postgres-native-sql",
      "ConfigMap/risk-service-config", "ConfigMap/risk-service-outbox-connector",
      "ConfigMap/simplematch-kafka-connect-config", "ConfigMap/simplematch-platform-config",
      "Deployment/account-service", "Deployment/kafka-connect", "Deployment/risk-service",
      "Job/account-service-flyway", "Job/kafka-topic-provisioning", "Job/postgres-bootstrap",
      "Job/postgres-publication-readiness", "Job/postgres-publications",
      "Job/risk-service-flyway", "NetworkPolicy/simplematch-java-services",
      "NetworkPolicy/simplematch-java-services-kubernetes-api",
      "NetworkPolicy/simplematch-kafka-connect", "PodDisruptionBudget/kafka",
      "PodDisruptionBudget/kafka-connect", "PodDisruptionBudget/postgres",
      "Role/account-service-configuration-reader", "Role/risk-service-configuration-reader",
      "RoleBinding/account-service-configuration-reader",
      "RoleBinding/risk-service-configuration-reader", "Service/account-service", "Service/kafka",
      "Service/kafka-connect", "Service/kafka-headless", "Service/postgres",
      "Service/risk-service", "ServiceAccount/account-service", "ServiceAccount/kafka-connect",
      "ServiceAccount/risk-service", "StatefulSet/kafka", "StatefulSet/postgres");

  @Test
  @Tag("manifest")
  void riskScenarioPreservesExactCanonicalResourcesAndPolicies() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var schemas = ManifestSchemas.prepare(root);
    final var source = documents(KubernetesProfile.parse(schemas.render("local")));
    final String rendered = schemas.renderRiskCommand();
    schemas.validate(rendered);
    final var selected = documents(KubernetesProfile.parse(rendered));
    assertEquals(REQUIRED_RESOURCES, selected.keySet());
    for (String identity : REQUIRED_RESOURCES) {
      assertEquals(source.get(identity), selected.get(identity), identity);
    }
    assertEquals(selected, documents(KubernetesProfile.render(root,
        new BoundedCommand(root, Map.of())).documents()));
  }

  private static Map<String, JsonNode> documents(List<JsonNode> selected) {
    return selected.stream().collect(Collectors.toMap(RiskCommandProfileTest::identity,
        document -> document));
  }

  private static String identity(JsonNode document) {
    return document.path("kind").asText() + "/"
        + document.path("metadata").path("name").asText();
  }

  @Test
  void requiresDedicatedOwnerCredentialsAndBootstrapJobsBeforeBuildingImages() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var commands = new BoundedCommand(root, java.util.Map.of());
    final var profile = KubernetesProfile.render(root, commands);
    RiskCommandDeployment.requireSourceIdentityAndCredentials(profile);
    final var noBootstrap = new KubernetesProfile(profile.documents().stream()
        .filter(document -> !"postgres-bootstrap".equals(
            document.at("/metadata/name").asText())).toList());
    assertTrue(assertThrows(IllegalStateException.class,
        () -> RiskCommandDeployment.requireSourceIdentityAndCredentials(noBootstrap))
        .getMessage().contains("initialization Job"));

    final var changed = profile.documents().stream()
        .map(document -> (JsonNode) document.deepCopy()).toList();
    for (var document : changed) {
      if ("risk-service-flyway".equals(document.at("/metadata/name").asText())) {
        ((ObjectNode)
            document.at("/spec/template/spec/containers/0")).remove("envFrom");
      }
    }
    assertTrue(assertThrows(IllegalStateException.class,
        () -> RiskCommandDeployment.requireSourceIdentityAndCredentials(
            new KubernetesProfile(changed))).getMessage().contains("dedicated logins"));
  }

  @Test
  void rendersTheCanonicalRm1DependenciesWithoutTheUnobservedMatchingFleet() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var commands = new BoundedCommand(root, java.util.Map.of());
    final var profile = KubernetesProfile.render(root, commands);
    assertEquals(java.util.List.of("account-service-flyway", "risk-service-flyway"),
        profile.migrationJobs());
    final var workloads = profile.documents().stream()
        .filter(document -> Set.of("Deployment", "StatefulSet", "Job")
            .contains(document.path("kind").asText()))
        .map(RiskCommandProfileTest::identity)
        .collect(Collectors.toSet());
    assertEquals(Set.of("Deployment/account-service", "Deployment/risk-service",
        "Deployment/kafka-connect", "StatefulSet/kafka",
        "StatefulSet/postgres", "Job/account-service-flyway", "Job/risk-service-flyway",
        "Job/kafka-topic-provisioning", "Job/postgres-bootstrap",
        "Job/postgres-publications", "Job/postgres-publication-readiness"), workloads);
    final var kafka = profile.documents().stream().filter(document ->
        "StatefulSet".equals(document.path("kind").asText())
            && "kafka".equals(document.path("metadata").path("name").asText()))
        .findFirst().orElseThrow();
    assertEquals(3, kafka.path("spec").path("replicas").asInt());
    assertTrue(profile.documents().stream().noneMatch(document ->
        "Lease".equals(document.path("kind").asText())));
  }
}
