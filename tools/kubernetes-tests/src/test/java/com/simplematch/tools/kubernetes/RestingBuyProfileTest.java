package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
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
        "market-data-projection", "marketdata-streamer", "query-service"),
        profile.javaServices());
    assertTrue(profile.runsMatching());
    assertTrue(profile.platformImages().stream()
        .noneMatch(image -> image.startsWith("quickfix-gateway:")));
    assertEquals(List.of("account-service-flyway", "risk-service-flyway",
        "persistence-flyway", "quickfix-gateway-flyway", "market-data-projection-flyway",
        "marketdata-streamer-flyway", "query-service-flyway"),
        profile.migrationJobs());
    assertTrue(profile.migrationJobs().stream().allMatch(name -> identities.contains("Job/" + name)));
    assertTrue(identities.containsAll(Set.of(
        "Deployment/account-service", "Deployment/risk-service", "Deployment/persistence",
        "StatefulSet/quickfix-gateway", "StatefulSet/matching", "StatefulSet/kafka",
        "StatefulSet/postgres", "Deployment/kafka-connect", "Job/persistence-flyway",
        "Deployment/redis", "Service/redis", "Deployment/market-data-projection",
        "Deployment/marketdata-streamer", "Service/marketdata-streamer",
        "Deployment/query-service", "Service/query-service",
        "ConfigMap/query-service-config", "Job/query-service-flyway",
        "Job/market-data-projection-flyway", "ConfigMap/market-data-projection-config",
        "Job/marketdata-streamer-flyway", "ConfigMap/marketdata-streamer-config",
        "Job/quickfix-gateway-flyway", "ConfigMap/account-service-outbox-connector",
        "ConfigMap/quickfix-gateway-quickfix-config", "ConfigMap/quickfix-gateway-fix-spec",
        "Role/matching-partition-lease-holder", "RoleBinding/matching-partition-lease-holder",
        "Service/matching-headless", "Service/quickfix-gateway-owner-0",
        "NetworkPolicy/simplematch-fix-ingress")));
    assertEquals(15, identities.stream().filter(value -> value.startsWith("Lease/")).count());
  }

  @Test
  void initializesStreamerSchemaOnlyForTheTradingProfile() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var commands = new BoundedCommand(root, java.util.Map.of());
    final var profile = KubernetesProfile.restingBuy(root, commands);
    final var job = profile.documents().stream().filter(document ->
        "Job".equals(document.path("kind").asText())
            && "marketdata-streamer-flyway".equals(
                document.path("metadata").path("name").asText())).findFirst().orElseThrow();
    final var pod = job.path("spec").path("template").path("spec");
    assertEquals("marketdata-streamer", pod.path("serviceAccountName").asText());
    final var values = java.util.stream.StreamSupport.stream(
        pod.path("containers").get(0).path("env").spliterator(), false)
        .collect(Collectors.toMap(node -> node.path("name").asText(), node -> node));
    assertEquals("marketdata-streamer",
        values.get("SIMPLEMATCH_FLYWAY_SERVICE_ID").path("value").asText());
    assertEquals("marketdata_streamer",
        values.get("SIMPLEMATCH_FLYWAY_SCHEMA").path("value").asText());
    assertEquals("postgres_dsn", values.get("SIMPLEMATCH_POSTGRES_DSN")
        .path("valueFrom").path("secretKeyRef").path("key").asText());
    final var risk = KubernetesProfile.render(root, commands);
    assertTrue(risk.migrationJobs().stream().noneMatch("marketdata-streamer-flyway"::equals));
    assertTrue(risk.documents().stream().noneMatch(document ->
        "marketdata-streamer-flyway".equals(document.path("metadata").path("name").asText())));
  }

  @Test
  void selectsDedicatedMarketDataConnectWithoutSharingCriticalWorkerIdentity() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var profile = KubernetesProfile.restingBuy(root, new BoundedCommand(root, java.util.Map.of()));
    final var deployment = profile.documents().stream()
        .filter(document -> "Deployment".equals(document.path("kind").asText())
            && "market-data-connect".equals(document.path("metadata").path("name").asText()))
        .findFirst().orElseThrow();
    assertEquals(2, deployment.path("spec").path("replicas").asInt());
    final var environment = deployment.path("spec").path("template").path("spec")
        .path("containers").get(0).path("env");
    final var values = java.util.stream.StreamSupport.stream(environment.spliterator(), false)
        .collect(Collectors.toMap(node -> node.path("name").asText(),
            node -> node.path("value").asText()));
    assertEquals("simplematch-market-data-connect-local", values.get("GROUP_ID"));
    assertEquals("simplematch-market-data-connect-configs", values.get("CONFIG_STORAGE_TOPIC"));
    assertEquals("simplematch-market-data-connect-offsets", values.get("OFFSET_STORAGE_TOPIC"));
    assertEquals("simplematch-market-data-connect-status", values.get("STATUS_STORAGE_TOPIC"));
    assertEquals("1", values.get("CONNECT_PRODUCER_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION"));
    final var connector = profile.documents().stream().filter(document ->
        "ConfigMap".equals(document.path("kind").asText())
            && "market-data-projection-outbox-connector".equals(
                document.path("metadata").path("name").asText())).findFirst().orElseThrow();
    final var mapper = new ObjectMapper();
    final var config = mapper.readTree(connector.path("data").path("connector.json").asText());
    final var compose = mapper.readTree(root.resolve(
        "deploy/compose/market-data-projection-outbox-connector.json").toFile());
    assertEquals(compose.path("name"), config.path("name"));
    for (var entry : compose.path("config").properties()) {
      if (!entry.getKey().startsWith("database.")) {
        assertEquals(entry.getValue(), config.path("config").path(entry.getKey()), entry.getKey());
      }
    }
    assertEquals("no_data", config.path("config").path("snapshot.mode").asText());
    assertEquals("1", config.path("config").path("tasks.max").asText());
    assertEquals("market_data_projection.market_data_events_outbox",
        config.path("config").path("table.include.list").asText());
    final var riskProfile = KubernetesProfile.render(root, new BoundedCommand(root, java.util.Map.of()));
    assertTrue(riskProfile.documents().stream().noneMatch(document ->
        document.path("metadata").path("name").asText().startsWith("market-data-connect")
            || "market-data-projection-outbox-connector".equals(
                document.path("metadata").path("name").asText())));
  }
}
