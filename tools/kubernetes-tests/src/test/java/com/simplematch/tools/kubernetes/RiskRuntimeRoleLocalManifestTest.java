package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.Test;

/** Checks the Local-only, run-owned credential boundary rendered for Risk's PostgreSQL role. */
class RiskRuntimeRoleLocalManifestTest {
  @Test
  void localRiskRuntimePasswordJobUsesPrivilegedOwnerAndDistinctRuntimeSecrets() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var profile = KubernetesProfile.render(root, new BoundedCommand(root, Map.of()));
    final JsonNode job = profile.documents().stream().filter(document ->
        "Job".equals(document.path("kind").asText())
            && "risk-service-runtime-credentials".equals(
                document.path("metadata").path("name").asText())).findFirst().orElseThrow();
    final JsonNode container = job.at("/spec/template/spec/containers/0");
    final Map<String, JsonNode> environment = StreamSupport.stream(
        container.path("env").spliterator(), false).collect(Collectors.toMap(
        node -> node.path("name").asText(), node -> node));
    assertEquals("simplematch-postgres-secrets",
        environment.get("PGPASSWORD").at("/valueFrom/secretKeyRef/name").asText());
    assertEquals("risk-service-secrets",
        environment.get("RISK_RUNTIME_PASSWORD").at("/valueFrom/secretKeyRef/name").asText());
    assertEquals("runtime_password",
        environment.get("RISK_RUNTIME_PASSWORD").at("/valueFrom/secretKeyRef/key").asText());
    assertTrue(container.path("command").toString().contains("psql"));
    assertEquals("risk-runtime-role-sql", job.at("/spec/template/spec/volumes/0/configMap/name")
        .asText());
    final JsonNode provisioner = profile.documents().stream().filter(document ->
        "ConfigMap".equals(document.path("kind").asText())
            && "risk-runtime-role-sql".equals(
                document.path("metadata").path("name").asText())).findFirst().orElseThrow();
    assertTrue(provisioner.at("/data/provision.sql").asText()
        .contains("ALTER ROLE risk_service_runtime"));
    assertTrue(provisioner.at("/data/provision.sql").asText()
        .contains("\\getenv risk_runtime_password RISK_RUNTIME_PASSWORD"));
  }
}
