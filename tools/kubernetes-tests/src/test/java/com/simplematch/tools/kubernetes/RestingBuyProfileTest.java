package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Protects the deployed public-order scenario from omitting its durable business owners. */
class RestingBuyProfileTest {
  private static final Set<String> TRACING_ENVIRONMENT = Set.of(
      "OTEL_SERVICE_NAME", "SIMPLEMATCH_OTEL_ENABLED", "SIMPLEMATCH_OTEL_GRPC_ENABLED",
      "MANAGEMENT_TRACING_SAMPLING_PROBABILITY",
      "MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT",
      "MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_TIMEOUT",
      "MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_CONNECT_TIMEOUT",
      "MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_MAX_QUEUE_SIZE",
      "MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_MAX_BATCH_SIZE",
      "MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_SCHEDULE_DELAY",
      "MANAGEMENT_OPENTELEMETRY_TRACING_LIMITS_MAX_ATTRIBUTES",
      "MANAGEMENT_OPENTELEMETRY_TRACING_LIMITS_MAX_ATTRIBUTE_VALUE_LENGTH");

  @Test
  @Tag("manifest")
  void telemetrySelectionPreservesTheCompleteCoreBackend() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var schemas = ManifestSchemas.prepare(root);
    final String local = schemas.render("local");
    final String resting = schemas.renderRestingBuy();
    schemas.validate(resting);
    final var source = new KubernetesProfile(KubernetesProfile.parse(local));
    final var rendered = KubernetesProfile.parse(resting);
    final var commands = new BoundedCommand(root, Map.of());
    final var trading = KubernetesProfile.selected(settings(root, "resting-buy", true), commands);
    assertEquals(rendered, trading.documents());
    requireBusinessParity(source, trading);
    final var diagnostics = trading.documents().stream()
        .filter(document -> "Deployment".equals(document.path("kind").asText()))
        .filter(document -> "observability".equals(
            document.at("/spec/template/metadata/labels/app.kubernetes.io~1component").asText()))
        .toList();
    assertEquals(Set.of("matching-metrics-exporter", "simplematch-prometheus",
        "simplematch-grafana", "simplematch-otel-collector", "simplematch-tempo"),
        diagnostics.stream().map(document -> document.at("/metadata/name").asText())
            .collect(Collectors.toSet()));
    for (var deployment : diagnostics) {
      final var pod = deployment.at("/spec/template/spec");
      final var container = pod.at("/containers/0");
      final String image = container.path("image").asText();
      assertTrue(image.contains("@sha256:"));
      assertFalse(trading.requiredPlatformImages().contains(image));
      assertEquals("IfNotPresent", container.path("imagePullPolicy").asText());
      assertEquals(1, deployment.at("/spec/replicas").asInt());
      assertFalse(pod.path("automountServiceAccountToken").asBoolean(true));
      assertTrue(container.at("/securityContext/runAsNonRoot").asBoolean());
      assertFalse(container.at("/securityContext/allowPrivilegeEscalation").asBoolean(true));
      assertTrue(container.at("/resources/limits").has("memory"));
      final String name = deployment.at("/metadata/name").asText();
      final var service = trading.documents().stream()
          .filter(document -> "Service".equals(document.path("kind").asText()))
          .filter(document -> name.equals(document.at("/metadata/name").asText()))
          .findFirst().orElseThrow();
      assertEquals("ClusterIP", service.at("/spec/type").asText());
      assertTrue(service.at("/spec/externalIPs").isMissingNode());
    }
    assertEquals(diagnostics.stream().map(document -> document.at("/metadata/name").asText())
        .collect(Collectors.toSet()), Set.copyOf(trading.observabilityDeployments()));
    assertTrue(source.observabilityDeployments().isEmpty());
    assertTrue(KubernetesProfile.selected(settings(root, "risk-command", false), commands)
        .observabilityDeployments().isEmpty());
    assertEquals(source.documents(),
        KubernetesProfile.selected(settings(root, "resting-buy", false), commands).documents());
    assertEquals(source.requiredPlatformImages(), trading.requiredPlatformImages());
  }

  private static KubernetesSettings settings(Path root, String scenario, boolean telemetry) {
    return new KubernetesSettings(root, root.resolve("out/verification/profile-test"),
        KubernetesSettings.coordinationDirectory(), LocalDate.of(2026, 8, 17),
        root.resolve("config/market-reference/approved/local/2026-08-17/market_reference.json"),
        "verification-local", new DockerContext("default"),
        scenario, MatchingTopologyProfile.LOCAL_5_400, telemetry);
  }

  private static void requireBusinessParity(KubernetesProfile ordinary, KubernetesProfile shared) {
    final var actual = shared.documents().stream().collect(Collectors.toMap(
        RestingBuyProfileTest::identity, document -> document));
    for (var expected : ordinary.documents()) {
      final String id = identity(expected);
      final var observed = actual.remove(id);
      assertEquals(withoutTelemetryEnvironment(expected),
          withoutTelemetryEnvironment(observed), id);
    }
    assertEquals(Set.of(
        "ConfigMap/simplematch-grafana-dashboard", "ConfigMap/simplematch-grafana-provisioning",
        "ConfigMap/simplematch-native-exporter-script",
        "ConfigMap/simplematch-otel-collector-config",
        "ConfigMap/simplematch-prometheus-config", "ConfigMap/simplematch-tempo-config",
        "Deployment/matching-metrics-exporter", "Deployment/simplematch-grafana",
        "Deployment/simplematch-otel-collector", "Deployment/simplematch-prometheus",
        "Deployment/simplematch-tempo",
        "NetworkPolicy/matching-metrics-exporter-egress",
        "NetworkPolicy/simplematch-grafana-egress",
        "NetworkPolicy/simplematch-grafana-tempo-egress",
        "NetworkPolicy/simplematch-otel-collector-access",
        "NetworkPolicy/simplematch-prometheus-egress", "NetworkPolicy/simplematch-tempo-access",
        "NetworkPolicy/unified-market-data-metrics-access",
        "Service/matching-metrics-exporter", "Service/simplematch-grafana",
        "Service/simplematch-otel-collector", "Service/simplematch-prometheus",
        "Service/simplematch-tempo", "Service/unified-market-data-metrics"), actual.keySet());
  }

  private static String identity(JsonNode document) {
    return document.path("kind").asText() + "/" + document.at("/metadata/name").asText();
  }

  private static JsonNode withoutTelemetryEnvironment(JsonNode document) {
    if (document == null || !Set.of("Deployment/account-service", "Deployment/risk-service",
        "Deployment/persistence", "Deployment/query-service", "StatefulSet/quickfix-gateway",
        "Deployment/unified-market-data")
        .contains(identity(document))) {
      return document;
    }
    final var copy = document.deepCopy();
    final String service = document.at("/metadata/name").asText();
    for (var container : copy.at("/spec/template/spec/containers")) {
      if (service.equals(container.path("name").asText())
          && container.path("env") instanceof ArrayNode environment) {
        for (int i = environment.size() - 1; i >= 0; i--) {
          final String name = environment.get(i).path("name").asText();
          if (TRACING_ENVIRONMENT.contains(name) || "OTEL_EXPORTER_OTLP_ENDPOINT".equals(name)
              || ("query-service".equals(service)
              && "MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE".equals(name))
              || ("unified-market-data".equals(service)
                  && Set.of("SIMPLEMATCH_UMD_METRICS_PORT", "SIMPLEMATCH_UMD_OTLP_ENDPOINT")
                      .contains(name))) {
            environment.remove(i);
          }
        }
      }
    }
    return copy;
  }

  @Test
  @Tag("manifest")
  void sharedDiagnosticsScrapeBootRuntimesWithoutExposingOrdinaryQueryMetrics()
      throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var commands = new BoundedCommand(root, Map.of());
    final var trading = KubernetesProfile.restingBuy(root, commands);
    final var ordinary = KubernetesProfile.core(root, commands);
    final var configuration = trading.documents().stream()
        .filter(document -> "ConfigMap".equals(document.path("kind").asText()))
        .filter(document -> "simplematch-prometheus-config".equals(
            document.at("/metadata/name").asText())).findFirst().orElseThrow();
    final var scrape = KubernetesProfile.parse(
        configuration.at("/data/prometheus.yml").asText()).getFirst().path("scrape_configs");
    final var targets = StreamSupport.stream(scrape.spliterator(), false)
        .collect(Collectors.toMap(job -> job.path("job_name").asText(),
            job -> job.path("metrics_path").asText() + "@"
                + job.at("/static_configs/0/targets/0").asText()));
    assertEquals("/actuator/prometheus@account-service:8080", targets.get("account-service"));
    assertEquals("/actuator/prometheus@persistence:8080", targets.get("persistence"));
    assertEquals("/actuator/prometheus@query-service:8086", targets.get("query-service"));
    assertEquals("/metrics@unified-market-data-metrics:9108", targets.get("unified-market-data"));
    final var unified = deploymentEnvironment(trading, "unified-market-data");
    assertEquals("9108", unified.get("SIMPLEMATCH_UMD_METRICS_PORT"));
    assertEquals("http://simplematch-otel-collector:4318/v1/traces",
        unified.get("SIMPLEMATCH_UMD_OTLP_ENDPOINT"));
    final var ordinaryUnified = deploymentEnvironment(ordinary, "unified-market-data");
    assertFalse(ordinaryUnified.containsKey("SIMPLEMATCH_UMD_METRICS_PORT"));
    assertFalse(ordinaryUnified.containsKey("SIMPLEMATCH_UMD_OTLP_ENDPOINT"));
    requireUnifiedMetricsAccess(trading);
    assertTrue(queryMetricsExposed(trading));
    assertFalse(queryMetricsExposed(ordinary));
    for (String service : List.of("account-service", "risk-service", "quickfix-gateway",
        "query-service", "persistence")) {
      final var tracing = deploymentEnvironment(trading, service);
      assertEquals(service, tracing.get("OTEL_SERVICE_NAME"));
      assertEquals("true", tracing.get("SIMPLEMATCH_OTEL_ENABLED"));
      assertEquals("http://simplematch-otel-collector:4318/v1/traces",
          tracing.get("MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT"));
      assertFalse(tracing.containsKey("OTEL_EXPORTER_OTLP_ENDPOINT"),
          service + " must not inherit a conflicting OpenTelemetry endpoint");
      assertEquals("128", tracing.get("MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_MAX_QUEUE_SIZE"));
      assertEquals("32", tracing.get("MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_MAX_BATCH_SIZE"));
      assertEquals("1s", tracing.get("MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_TIMEOUT"));
      assertEquals("200ms", tracing.get(
          "MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_CONNECT_TIMEOUT"));
      assertEquals("500ms", tracing.get(
          "MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_SCHEDULE_DELAY"));
      assertEquals("32", tracing.get("MANAGEMENT_OPENTELEMETRY_TRACING_LIMITS_MAX_ATTRIBUTES"));
      assertEquals("64", tracing.get(
          "MANAGEMENT_OPENTELEMETRY_TRACING_LIMITS_MAX_ATTRIBUTE_VALUE_LENGTH"));
      assertEquals("1.0", tracing.get("MANAGEMENT_TRACING_SAMPLING_PROBABILITY"));
      if (Set.of("account-service", "risk-service", "quickfix-gateway").contains(service)) {
        assertEquals("true", tracing.get("SIMPLEMATCH_OTEL_GRPC_ENABLED"));
      } else {
        assertFalse(tracing.containsKey("SIMPLEMATCH_OTEL_GRPC_ENABLED"));
      }
      final var ordinaryEnvironment = deploymentEnvironment(ordinary, service);
      assertTrue(ordinaryEnvironment.keySet().stream().noneMatch(name ->
          TRACING_ENVIRONMENT.contains(name) && !"OTEL_SERVICE_NAME".equals(name)));
      if (ordinaryEnvironment.containsKey("OTEL_SERVICE_NAME")) {
        assertEquals(service, ordinaryEnvironment.get("OTEL_SERVICE_NAME"));
      }
    }
    final var collector = trading.documents().stream()
        .filter(document -> "NetworkPolicy/simplematch-otel-collector-access"
            .equals(identity(document))).findFirst().orElseThrow();
    final var ingress = collector.at("/spec/ingress");
    assertEquals(1, ingress.size());
    assertEquals(1, ingress.at("/0/from").size());
    final var peers = ingress.at("/0/from/0/podSelector/matchExpressions");
    assertEquals(1, peers.size());
    assertEquals("app.kubernetes.io/name", peers.at("/0/key").asText());
    assertEquals("In", peers.at("/0/operator").asText());
    assertEquals(Set.of("account-service", "risk-service", "quickfix-gateway",
        "query-service", "persistence", "unified-market-data"), StreamSupport.stream(
        peers.at("/0/values").spliterator(), false).map(JsonNode::asText)
        .collect(Collectors.toSet()));
    assertEquals(1, ingress.at("/0/ports").size());
    assertEquals(4318, ingress.at("/0/ports/0/port").asInt());
  }

  private static void requireUnifiedMetricsAccess(KubernetesProfile trading) {
    final var service = trading.documents().stream()
        .filter(document -> "Service/unified-market-data-metrics".equals(identity(document)))
        .findFirst().orElseThrow().path("spec");
    assertEquals("ClusterIP", service.path("type").asText());
    assertEquals("unified-market-data", service.at("/selector/app.kubernetes.io~1name").asText());
    assertEquals(9108, service.at("/ports/0/port").asInt());
    assertEquals(9108, service.at("/ports/0/targetPort").asInt());
    assertEquals(1, service.path("ports").size());
    final var policy = trading.documents().stream()
        .filter(document -> "NetworkPolicy/unified-market-data-metrics-access"
            .equals(identity(document))).findFirst().orElseThrow().path("spec");
    assertEquals("unified-market-data",
        policy.at("/podSelector/matchLabels/app.kubernetes.io~1name").asText());
    assertEquals(1, policy.path("ingress").size());
    assertEquals(1, policy.at("/ingress/0/from").size());
    assertEquals("simplematch-prometheus",
        policy.at("/ingress/0/from/0/podSelector/matchLabels/app.kubernetes.io~1name").asText());
    assertEquals(1, policy.at("/ingress/0/ports").size());
    assertEquals(9108, policy.at("/ingress/0/ports/0/port").asInt());
  }

  private static Map<String, String> deploymentEnvironment(
      KubernetesProfile profile, String service) {
    final var deployment = profile.documents().stream()
        .filter(document -> Set.of("Deployment", "StatefulSet")
            .contains(document.path("kind").asText()))
        .filter(document -> service.equals(document.at("/metadata/name").asText()))
        .findFirst().orElseThrow();
    return StreamSupport.stream(deployment.at("/spec/template/spec/containers/0/env").spliterator(),
        false).collect(Collectors.toMap(env -> env.path("name").asText(),
            env -> env.path("value").asText()));
  }

  private static boolean queryMetricsExposed(KubernetesProfile profile) {
    return "health,info,metrics,prometheus".equals(
        deploymentEnvironment(profile, "query-service")
            .get("MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE"));
  }

  @Test
  void requiresBootstrapAndPublicationReadinessBeforeDeployingUnified() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var commands = new BoundedCommand(root, Map.of());
    final var trading = KubernetesProfile.restingBuy(root, commands);
    RiskCommandDeployment.requireDatabaseBootstrap(trading);
    final var noReadiness = new KubernetesProfile(trading.documents().stream()
        .filter(document -> !"postgres-publication-readiness".equals(
            document.at("/metadata/name").asText())).toList());
    assertTrue(Assertions.assertThrows(IllegalStateException.class,
        () -> RiskCommandDeployment.requireDatabaseBootstrap(noReadiness))
        .getMessage().contains("initialization Job"));
  }

  @Test
  void selectsTradingOwnersMarketDataAndQueryWithRunOwnedResources() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var profile = KubernetesProfile.restingBuy(root, new BoundedCommand(root, Map.of()));
    final var identities = profile.documents().stream().map(document ->
        document.path("kind").asText() + "/" + document.path("metadata").path("name").asText())
        .collect(Collectors.toSet());
    assertEquals(Set.of("account-service", "risk-service", "persistence", "quickfix-gateway",
        "unified-market-data", "query-service"),
        profile.javaServices());
    assertTrue(profile.runsMatching());
    assertTrue(profile.requiredPlatformImages().stream()
        .noneMatch(image -> image.startsWith("quickfix-gateway:")));
    assertEquals(List.of("account-service-flyway", "risk-service-flyway",
        "persistence-flyway", "quickfix-gateway-flyway", "unified-market-data-flyway",
        "query-service-flyway"),
        profile.migrationJobs());
    assertTrue(profile.migrationJobs().stream()
        .allMatch(name -> identities.contains("Job/" + name)));
    assertTrue(identities.containsAll(Set.of(
        "Deployment/account-service", "Deployment/risk-service", "Deployment/persistence",
        "StatefulSet/quickfix-gateway", "StatefulSet/matching", "StatefulSet/kafka",
        "StatefulSet/postgres", "Deployment/kafka-connect", "Job/persistence-flyway",
        "Deployment/unified-market-data", "Service/unified-market-data",
        "Deployment/query-service", "Service/query-service",
        "ConfigMap/query-service-config", "Job/query-service-flyway",
        "Job/unified-market-data-flyway", "ServiceAccount/unified-market-data",
        "Job/quickfix-gateway-flyway", "ConfigMap/account-service-outbox-connector",
        "ConfigMap/quickfix-gateway-quickfix-config", "ConfigMap/quickfix-gateway-fix-spec",
        "ConfigMap/postgres-native-sql",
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
    final var matchingContainer = matching.at("/spec/template/spec/containers/0");
    assertEquals("matching", matchingContainer.at("/name").asText());
    assertEquals("/app/simplematch-matching", matchingContainer.at("/command/0").asText());
    assertEquals("/dev/termination-log", matchingContainer.at("/terminationMessagePath").asText());
    assertEquals("File", matchingContainer.at("/terminationMessagePolicy").asText());
    final var role = profile.documents().stream().filter(document ->
        "Role".equals(document.path("kind").asText())
            && "matching-partition-lease-holder".equals(
                document.path("metadata").path("name").asText())).findFirst().orElseThrow();
    assertEquals(Set.of("matching-partition-00", "matching-partition-01",
        "matching-partition-02", "matching-partition-03", "matching-partition-04"),
        StreamSupport.stream(role.at("/rules/0/resourceNames").spliterator(), false)
            .map(JsonNode::asText).collect(Collectors.toSet()));
    assertEquals(Set.of("get", "patch", "update"),
        StreamSupport.stream(role.at("/rules/0/verbs").spliterator(), false)
            .map(JsonNode::asText).collect(Collectors.toSet()));
    assertEquals(Set.of("matching-0", "matching-1", "matching-2", "matching-3", "matching-4"),
        StreamSupport.stream(role.at("/rules/1/resourceNames").spliterator(), false)
            .map(JsonNode::asText).collect(Collectors.toSet()));
    assertEquals(Set.of("pods"), StreamSupport.stream(
        role.at("/rules/1/resources").spliterator(), false)
        .map(JsonNode::asText).collect(Collectors.toSet()));
    assertEquals(Set.of("get"), StreamSupport.stream(
        role.at("/rules/1/verbs").spliterator(), false)
        .map(JsonNode::asText).collect(Collectors.toSet()));
  }

  @Test
  void localPostgresAndConnectUseTheSameFreshRunDatabase() throws Exception {
    final String runId = "e22d8fac-b8ca-481e-aeef-52f76c1cc370";
    assertEquals("simplematch_run_e22d8facb8ca481eaeef52f76c1cc370",
        LocalPostgresIdentity.database(runId));
    Assertions.assertThrows(IllegalArgumentException.class,
        () -> LocalPostgresIdentity.database("not-a-verification-uuid"));

    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var profile = KubernetesProfile.restingBuy(root,
        new BoundedCommand(root, Map.of()));
    final var postgres = profile.documents().stream().filter(document ->
        "StatefulSet".equals(document.path("kind").asText())
            && "postgres".equals(document.at("/metadata/name").asText()))
        .findFirst().orElseThrow();
    final var container = postgres.at("/spec/template/spec/containers/0");
    assertEquals("cluster_name=$(POSTGRES_DB)", container.at("/args/3").asText());
    final var env = StreamSupport.stream(container.path("env").spliterator(), false)
        .collect(Collectors.toMap(item -> item.path("name").asText(), item -> item));
    assertEquals("postgres-run-config",
        env.get("POSTGRES_DB").at("/valueFrom/configMapKeyRef/name").asText());
    assertEquals("database",
        env.get("POSTGRES_DB").at("/valueFrom/configMapKeyRef/key").asText());
    assertEquals("$(POSTGRES_DB)", env.get("PGDATABASE").path("value").asText());

    final var connect = profile.documents().stream().filter(document ->
        "Deployment".equals(document.path("kind").asText())
            && "kafka-connect".equals(document.at("/metadata/name").asText()))
        .findFirst().orElseThrow();
    final var connectEnv = StreamSupport.stream(
        connect.at("/spec/template/spec/containers/0/env").spliterator(), false)
        .collect(Collectors.toMap(item -> item.path("name").asText(), item -> item));
    assertEquals("postgres-run-config", connectEnv.get("SIMPLEMATCH_POSTGRES_DBNAME")
        .at("/valueFrom/configMapKeyRef/name").asText());
  }

  @Test
  void initializesUnifiedMarketDataSchemaOnlyForTheTradingProfile() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var commands = new BoundedCommand(root, Map.of());
    final var profile = KubernetesProfile.restingBuy(root, commands);
    final var job = profile.documents().stream().filter(document ->
        "Job".equals(document.path("kind").asText())
            && "unified-market-data-flyway".equals(
                document.path("metadata").path("name").asText())).findFirst().orElseThrow();
    assertTrue(profile.migrationJobs().contains(job.at("/metadata/name").asText()));
    final var risk = KubernetesProfile.render(root, commands);
    assertTrue(risk.migrationJobs().stream().noneMatch("unified-market-data-flyway"::equals));
    assertTrue(risk.documents().stream().noneMatch(document ->
        "unified-market-data-flyway".equals(document.path("metadata").path("name").asText())));
  }

  @Test
  void selectsOnlyTheDurableCriticalConnectWorkersAndSources() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var profile = KubernetesProfile.restingBuy(root,
        new BoundedCommand(root, Map.of()));
    final var criticalDeployment = profile.documents().stream()
        .filter(document -> "Deployment".equals(document.path("kind").asText())
            && "kafka-connect".equals(document.path("metadata").path("name").asText()))
        .findFirst().orElseThrow();
    assertEquals(2, criticalDeployment.path("spec").path("replicas").asInt());
    final var criticalValues = StreamSupport.stream(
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
    final var slots = new HashSet<String>();
    final var publications = new HashSet<String>();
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
    assertEquals(Set.of("risk-service-outbox-connector", "account-service-outbox-connector"),
        profile.documents().stream()
            .filter(document -> "ConfigMap".equals(document.path("kind").asText())
                && document.path("data").has("connector.json"))
            .map(document -> document.at("/metadata/name").asText())
            .collect(Collectors.toSet()));
  }

  @Test
  void unifiedMarketDataHasOneBoundedSourceBackedGrpcPod() throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final var profile = KubernetesProfile.restingBuy(root,
        new BoundedCommand(root, Map.of()));
    final var documents = profile.documents();
    final var deployment = documents.stream().filter(document ->
        "Deployment".equals(document.path("kind").asText())
            && "unified-market-data".equals(document.at("/metadata/name").asText()))
        .findFirst().orElseThrow();
    assertEquals(1, deployment.at("/spec/replicas").asInt());
    assertEquals("Recreate", deployment.at("/spec/strategy/type").asText());
    final var tolerations = deployment.at("/spec/template/spec/tolerations");
    final var retained = StreamSupport.stream(tolerations.spliterator(), false)
        .collect(Collectors.toMap(value -> value.path("key").asText(),
            value -> value.path("tolerationSeconds").asInt()));
    assertEquals(Map.of("simplematch.io/portable-workload", 30,
        "node.kubernetes.io/not-ready", 30, "node.kubernetes.io/unreachable", 30), retained);
    final var container = deployment.at("/spec/template/spec/containers/0");
    assertEquals("unified-market-data", container.path("name").asText());
    assertEquals("simplematch/unified-market-data:local", container.path("image").asText());
    assertEquals(50053, container.at("/ports/0/containerPort").asInt());
    assertTrue(container.at("/resources/requests/memory").isTextual());
    assertTrue(container.at("/resources/limits/memory").isTextual());
    assertTrue(container.at("/resources/requests/cpu").isTextual());
    assertTrue(container.at("/resources/limits/cpu").isTextual());
    final var environment = StreamSupport.stream(
        container.path("env").spliterator(), false).collect(Collectors.toMap(
            node -> node.path("name").asText(), node -> node.path("value").asText()));
    assertEquals("true", environment.get("SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED"));
    assertEquals("50053", environment.get("SIMPLEMATCH_UNIFIED_GRPC_PORT"));
    final var service = documents.stream().filter(document ->
        "Service".equals(document.path("kind").asText())
            && "unified-market-data".equals(document.at("/metadata/name").asText()))
        .findFirst().orElseThrow();
    assertEquals(50053, service.at("/spec/ports/0/port").asInt());
    assertEquals("grpc", service.at("/spec/ports/0/targetPort").asText());
    assertEquals("unified-market-data", deployment.at("/spec/template/spec/serviceAccountName")
        .asText());
    assertTrue(container.path("env").toString().contains("unified-market-data-secrets"));
    for (String name : List.of("account-service", "risk-service", "persistence",
        "query-service")) {
      final var application = documents.stream().filter(document ->
          "Deployment".equals(document.path("kind").asText())
              && name.equals(document.at("/metadata/name").asText()))
          .findFirst().orElseThrow();
      assertEquals(1, application.at("/spec/replicas").asInt(), name);
      assertEquals("Recreate", application.at("/spec/strategy/type").asText(), name);
    }
  }
}
