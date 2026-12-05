package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class RiskCommandProfileTest {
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
        .map(document -> document.path("kind").asText() + "/"
            + document.path("metadata").path("name").asText())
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
