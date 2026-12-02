package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Protects the deployed public-order scenario from omitting its durable business owners. */
class RestingBuyProfileTest {
  @Test
  void selectsTradingOwnersMarketDataAndQueryWithRunOwnedResources() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var profile = KubernetesProfile.restingBuy(root, new BoundedCommand(root, java.util.Map.of()));
    final var identities = profile.documents().stream().map(document ->
        document.path("kind").asText() + "/" + document.path("metadata").path("name").asText())
        .collect(Collectors.toSet());
    assertEquals(Set.of("account-service", "risk-service", "persistence", "quickfix-gateway",
        "unified-market-data", "query-service"),
        profile.javaServices());
    assertEquals(Set.of("account-service", "risk-service", "persistence", "quickfix-gateway",
        "market-data-projection", "query-service"), profile.javaImageServices());
    assertTrue(profile.runsMatching());
    assertTrue(profile.platformImages().stream()
        .noneMatch(image -> image.startsWith("quickfix-gateway:")));
    assertEquals(List.of("account-service-flyway", "risk-service-flyway",
        "persistence-flyway", "quickfix-gateway-flyway", "market-data-projection-flyway",
        "query-service-flyway"),
        profile.migrationJobs());
    assertTrue(profile.migrationJobs().stream().allMatch(name -> identities.contains("Job/" + name)));
    assertTrue(identities.containsAll(Set.of(
        "Deployment/account-service", "Deployment/risk-service", "Deployment/persistence",
        "StatefulSet/quickfix-gateway", "StatefulSet/matching", "StatefulSet/kafka",
        "StatefulSet/postgres", "Deployment/kafka-connect", "Job/persistence-flyway",
        "Deployment/unified-market-data", "Service/unified-market-data",
        "Deployment/query-service", "Service/query-service",
        "ConfigMap/query-service-config", "Job/query-service-flyway",
        "Job/market-data-projection-flyway", "ConfigMap/market-data-projection-config",
        "ServiceAccount/market-data-projection",
        "Job/quickfix-gateway-flyway", "ConfigMap/account-service-outbox-connector",
        "ConfigMap/quickfix-gateway-quickfix-config", "ConfigMap/quickfix-gateway-fix-spec",
        "Role/matching-partition-lease-holder", "RoleBinding/matching-partition-lease-holder",
        "Service/matching-headless", "Service/quickfix-gateway-owner-0",
        "NetworkPolicy/simplematch-fix-ingress")));
    assertEquals(Set.of("Lease/matching-partition-00", "Lease/matching-partition-01",
        "Lease/matching-partition-02", "Lease/matching-partition-03",
        "Lease/matching-partition-04"),
        identities.stream().filter(value -> value.startsWith("Lease/"))
            .collect(Collectors.toSet()));
    final var matching = profile.documents().stream().filter(document ->
        "StatefulSet".equals(document.path("kind").asText())
            && "matching".equals(document.path("metadata").path("name").asText()))
        .findFirst().orElseThrow();
    assertEquals(5, matching.path("spec").path("replicas").asInt());
    assertEquals("Retain", matching.at("/spec/persistentVolumeClaimRetentionPolicy/whenScaled")
        .asText());
    assertEquals("ReadWriteOncePod", matching.at(
        "/spec/volumeClaimTemplates/0/spec/accessModes/0").asText());
    final var role = profile.documents().stream().filter(document ->
        "Role".equals(document.path("kind").asText())
            && "matching-partition-lease-holder".equals(
                document.path("metadata").path("name").asText())).findFirst().orElseThrow();
    assertEquals(Set.of("matching-partition-00", "matching-partition-01",
        "matching-partition-02", "matching-partition-03", "matching-partition-04"),
        java.util.stream.StreamSupport.stream(role.at("/rules/0/resourceNames").spliterator(),
            false).map(com.fasterxml.jackson.databind.JsonNode::asText).collect(Collectors.toSet()));
    assertEquals(Set.of("get", "patch", "update"),
        java.util.stream.StreamSupport.stream(role.at("/rules/0/verbs").spliterator(), false)
            .map(com.fasterxml.jackson.databind.JsonNode::asText).collect(Collectors.toSet()));
  }

  @Test
  void initializesUnifiedMarketDataSchemaOnlyForTheTradingProfile() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var commands = new BoundedCommand(root, java.util.Map.of());
    final var profile = KubernetesProfile.restingBuy(root, commands);
    final var job = profile.documents().stream().filter(document ->
        "Job".equals(document.path("kind").asText())
            && "market-data-projection-flyway".equals(
                document.path("metadata").path("name").asText())).findFirst().orElseThrow();
    final var pod = job.path("spec").path("template").path("spec");
    assertEquals("market-data-projection", pod.path("serviceAccountName").asText());
    final var values = java.util.stream.StreamSupport.stream(
        pod.path("containers").get(0).path("env").spliterator(), false)
        .collect(Collectors.toMap(node -> node.path("name").asText(), node -> node));
    assertEquals("market-data-projection",
        values.get("SIMPLEMATCH_FLYWAY_SERVICE_ID").path("value").asText());
    assertEquals("market_data_projection",
        values.get("SIMPLEMATCH_FLYWAY_SCHEMA").path("value").asText());
    assertEquals("postgres_dsn", values.get("SIMPLEMATCH_POSTGRES_DSN")
        .path("valueFrom").path("secretKeyRef").path("key").asText());
    final var risk = KubernetesProfile.render(root, commands);
    assertTrue(risk.migrationJobs().stream().noneMatch("market-data-projection-flyway"::equals));
    assertTrue(risk.documents().stream().noneMatch(document ->
        "market-data-projection-flyway".equals(document.path("metadata").path("name").asText())));
  }

  @Test
  void selectsOnlyTheDurableCriticalConnectWorkersAndSources() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var profile = KubernetesProfile.restingBuy(root, new BoundedCommand(root, java.util.Map.of()));
    final var criticalDeployment = profile.documents().stream()
        .filter(document -> "Deployment".equals(document.path("kind").asText())
            && "kafka-connect".equals(document.path("metadata").path("name").asText()))
        .findFirst().orElseThrow();
    assertEquals(2, criticalDeployment.path("spec").path("replicas").asInt());
    final var criticalValues = java.util.stream.StreamSupport.stream(
        criticalDeployment.at("/spec/template/spec/containers/0/env").spliterator(), false)
        .collect(Collectors.toMap(node -> node.path("name").asText(),
            node -> node.path("value").asText()));
    assertEquals("simplematch-connect-local", criticalValues.get("GROUP_ID"));
    assertEquals("simplematch-connect-configs", criticalValues.get("CONFIG_STORAGE_TOPIC"));
    assertEquals("simplematch-connect-offsets", criticalValues.get("OFFSET_STORAGE_TOPIC"));
    assertEquals("simplematch-connect-status", criticalValues.get("STATUS_STORAGE_TOPIC"));
    for (String env : List.of("CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR",
        "CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR", "CONNECT_STATUS_STORAGE_REPLICATION_FACTOR")) {
      assertEquals("3", criticalValues.get(env));
    }
    final var mapper = new ObjectMapper();
    final var slots = new java.util.HashSet<String>();
    final var publications = new java.util.HashSet<String>();
    for (String name : List.of("risk-service-outbox", "account-service-outbox")) {
      final var source = profile.documents().stream()
          .filter(document -> "ConfigMap".equals(document.path("kind").asText())
              && (name + "-connector").equals(
                  document.path("metadata").path("name").asText()))
          .findFirst().orElseThrow();
      final var contract = mapper.readTree(source.path("data").path("connector.json").asText());
      assertEquals("1", contract.path("config").path("tasks.max").asText());
      assertTrue(slots.add(contract.path("config").path("slot.name").asText()));
      assertTrue(publications.add(contract.path("config").path("publication.name").asText()));
    }
    assertEquals(2, slots.size());
    assertEquals(2, publications.size());
    assertFalse(profile.documents().stream().anyMatch(document -> Set.of(
        "market-data-connect", "market-data-projection-outbox-connector",
        "simplematch-market-data-connect-config", "simplematch-market-data-connect")
        .contains(document.path("metadata").path("name").asText())));
    final var riskProfile = KubernetesProfile.render(root, new BoundedCommand(root, java.util.Map.of()));
    assertTrue(riskProfile.documents().stream().noneMatch(document ->
        document.path("metadata").path("name").asText().startsWith("market-data-connect")
            || "market-data-projection-outbox-connector".equals(
                document.path("metadata").path("name").asText())));
  }

  @Test
  void unifiedMarketDataHasOneBoundedSourceBackedGrpcPod() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var profile = KubernetesProfile.restingBuy(root, new BoundedCommand(root, java.util.Map.of()));
    final var documents = profile.documents();
    final var deployment = documents.stream().filter(document ->
        "Deployment".equals(document.path("kind").asText())
            && "unified-market-data".equals(document.at("/metadata/name").asText()))
        .findFirst().orElseThrow();
    assertEquals(1, deployment.at("/spec/replicas").asInt());
    assertEquals("Recreate", deployment.at("/spec/strategy/type").asText());
    final var container = deployment.at("/spec/template/spec/containers/0");
    assertEquals("unified-market-data", container.path("name").asText());
    assertEquals("simplematch/market-data-projection:local", container.path("image").asText());
    assertEquals(50053, container.at("/ports/0/containerPort").asInt());
    assertTrue(container.at("/resources/requests/memory").isTextual());
    assertTrue(container.at("/resources/limits/memory").isTextual());
    assertTrue(container.at("/resources/requests/cpu").isTextual());
    assertTrue(container.at("/resources/limits/cpu").isTextual());
    final var environment = java.util.stream.StreamSupport.stream(
        container.path("env").spliterator(), false).collect(Collectors.toMap(
            node -> node.path("name").asText(), node -> node.path("value").asText()));
    assertEquals("true", environment.get("SIMPLEMATCH_MARKET_DATA_PROJECTION_UNIFIED_ENABLED"));
    assertEquals("50053", environment.get("SIMPLEMATCH_MARKET_DATA_PROJECTION_UNIFIED_GRPC_PORT"));
    final var service = documents.stream().filter(document ->
        "Service".equals(document.path("kind").asText())
            && "unified-market-data".equals(document.at("/metadata/name").asText()))
        .findFirst().orElseThrow();
    assertEquals(50053, service.at("/spec/ports/0/port").asInt());
    assertEquals("grpc", service.at("/spec/ports/0/targetPort").asText());
    final var config = documents.stream().filter(document ->
        "ConfigMap".equals(document.path("kind").asText())
            && "market-data-projection-config".equals(document.at("/metadata/name").asText()))
        .findFirst().orElseThrow();
    final var yaml = new ObjectMapper(new YAMLFactory()).readTree(
        config.at("/data/application.yaml").asText());
    assertTrue(yaml.at("/simplematch/market-data-projection/matching-events/enabled").asBoolean());
    assertTrue(yaml.at("/simplematch/market-data-projection/unified/enabled").asBoolean());
    assertFalse(yaml.at("/simplematch/market-data-projection/redis/enabled").asBoolean(true));
    assertFalse(yaml.at("/simplematch/market-data-projection/marketdata-events/enabled")
        .asBoolean(true));
    for (String name : List.of("account-service", "risk-service", "persistence",
        "query-service")) {
      final var application = documents.stream().filter(document ->
          "Deployment".equals(document.path("kind").asText())
              && name.equals(document.at("/metadata/name").asText()))
          .findFirst().orElseThrow();
      assertEquals(1, application.at("/spec/replicas").asInt(), name);
      assertEquals("Recreate", application.at("/spec/strategy/type").asText(), name);
    }
    final var retired = Set.of("redis", "market-data-projection", "marketdata-streamer",
        "market-data-connect");
    assertFalse(documents.stream().anyMatch(document -> Set.of("Deployment", "Service")
        .contains(document.path("kind").asText())
        && retired.contains(document.at("/metadata/name").asText())));
    assertFalse(documents.stream().anyMatch(document ->
        "PodDisruptionBudget".equals(document.path("kind").asText())
            && Set.of("unified-market-data", "account-service", "risk-service", "persistence",
                "query-service", "market-data-projection")
                .contains(document.at("/metadata/name").asText())));
  }
}
