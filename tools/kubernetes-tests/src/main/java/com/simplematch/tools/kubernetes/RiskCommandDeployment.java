package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Deploys canonical business dependencies in their explicit migration/topic/barrier order. */
final class RiskCommandDeployment {
  private final KubernetesSettings settings;
  private final KubernetesPrerequisites inputs;
  private final KubernetesImages images;
  private final KubernetesScenarioTarget target;
  private final String controlPlaneIp;

  RiskCommandDeployment(KubernetesSettings settings, KubernetesPrerequisites inputs,
      KubernetesImages images, KubernetesScenarioTarget target, String controlPlaneIp) {
    this.settings = settings;
    this.inputs = inputs;
    this.images = images;
    this.target = target;
    this.controlPlaneIp = controlPlaneIp;
  }

  void start() throws Exception {
    start(null, null, null);
  }

  void start(KubernetesFixCredentials credentials, KubernetesGatewayAdmission admission,
      KubernetesQueryCredentials queryCredentials)
      throws Exception {
    if (inputs.profile().runsMatching()
        && (credentials == null || admission == null || queryCredentials == null)) {
      throw new IllegalArgumentException("public FIX deployment requires run-owned access");
    }
    createInfrastructure();
    configureInputs(credentials, admission, queryCredentials);
    for (String name : java.util.List.of("postgres", "kafka")) {
      createNamed(name);
    }
    target.client().waitFor("jsonpath={.status.readyReplicas}=3", "statefulset/kafka");
    target.client().waitFor("jsonpath={.status.readyReplicas}=1", "statefulset/postgres");
    final var jobs = new java.util.ArrayList<>(inputs.profile().migrationJobs());
    jobs.add("kafka-topic-provisioning");
    for (String name : jobs) {
      createNamed(name);
      KubernetesJobs.awaitComplete(target.client(), name, target.run());
    }
    publishOpenBarriers();
    KindHealth.requireStable(target.client(), target.run().evidence(), "after-bootstrap");
    startBusinessServices();
  }

  private void createInfrastructure() throws Exception {
    for (var document : inputs.profile().documents()) {
      if (Set.of("Deployment", "StatefulSet", "Job")
          .contains(document.path("kind").asText())) {
        continue;
      }
      if ("NetworkPolicy".equals(document.path("kind").asText())
          && "simplematch-java-services-kubernetes-api".equals(
              document.path("metadata").path("name").asText())) {
        target.create(KindApiEgress.bind(document, controlPlaneIp));
        Files.write(target.run().evidence().resolve("kind-api-egress.json"),
            new ObjectMapper().writeValueAsBytes(Map.of(
                "policy", "simplematch-java-services-kubernetes-api",
                "source_cidr", "172.18.0.0/16",
                "run_control_plane_cidr", controlPlaneIp + "/32")));
      } else {
        target.create(document);
      }
    }
  }

  private void startBusinessServices() throws Exception {
    if (inputs.profile().javaServices().contains("market-data-projection")) {
      startWorkload("deployment", "redis");
    }
    for (String name : java.util.List.of(
        "account-service", "risk-service", "persistence", "kafka-connect")) {
      if ("kafka-connect".equals(name) || inputs.profile().javaServices().contains(name)) {
        startWorkload("deployment", name);
      }
    }
    final var connectors = new KubernetesConnectors(target);
    connectors.register("risk-service-outbox");
    if (inputs.profile().javaServices().contains("query-service")) {
      startWorkload("deployment", "query-service");
    }
    if (inputs.profile().runsMatching()) {
      connectors.register("account-service-outbox");
      startWorkload("statefulset", "matching");
      startWorkload("statefulset", "quickfix-gateway");
    }
    if (inputs.profile().javaServices().contains("market-data-projection")) {
      startWorkload("deployment", "market-data-connect");
      requireEmptyMarketDataCapture();
      connectors.register("market-data-projection-outbox");
      awaitFreshMarketDataCapture();
      startWorkload("deployment", "market-data-projection");
    }
    if (inputs.profile().javaServices().contains("marketdata-streamer")) {
      startWorkload("deployment", "marketdata-streamer");
    }
  }

  /** Rejects use of the fresh initialization procedure on any preexisting capture history. */
  private void requireEmptyMarketDataCapture() throws Exception {
    final String fresh = new KubernetesPostgres(target).execute(
        """
        SELECT NOT EXISTS (SELECT 1 FROM market_data_projection.market_data_events_outbox)
          AND NOT EXISTS (SELECT 1 FROM pg_replication_slots
            WHERE slot_name = 'market_data_projection_outbox')
          AND NOT EXISTS (SELECT 1 FROM pg_publication
            WHERE pubname = 'dbz_market_data_projection_outbox')
        """, Map.of()).trim();
    if (!"t".equals(fresh)) {
      throw new IllegalStateException("Market Data fresh capture requires an empty history");
    }
  }

  /** Requires the fresh source's logical streaming boundary before any projection writes. */
  private void awaitFreshMarketDataCapture() throws Exception {
    final var postgres = new KubernetesPostgres(target);
    final var capture = postgres.await(
        """
        SELECT json_build_object(
          'slot', s.slot_name, 'restartLsn', s.restart_lsn::text,
          'confirmedFlushLsn', s.confirmed_flush_lsn::text,
          'streaming', r.state = 'streaming',
          'emptyOutbox', NOT EXISTS (
            SELECT 1 FROM market_data_projection.market_data_events_outbox),
          'publicationTables', (SELECT count(*) FROM pg_publication_tables
            WHERE pubname = 'dbz_market_data_projection_outbox'),
          'correctTable', EXISTS (SELECT 1 FROM pg_publication_tables
            WHERE pubname = 'dbz_market_data_projection_outbox'
              AND schemaname = 'market_data_projection'
              AND tablename = 'market_data_events_outbox')
        )
        FROM pg_replication_slots s
        JOIN pg_stat_replication r ON r.pid = s.active_pid
        WHERE s.slot_name = 'market_data_projection_outbox'
          AND s.plugin = 'pgoutput' AND s.active
          AND s.database = current_database()
          AND s.restart_lsn IS NOT NULL AND s.confirmed_flush_lsn IS NOT NULL
        """, Map.of(), value -> value.path("streaming").asBoolean()
            && value.path("emptyOutbox").asBoolean()
            && value.path("publicationTables").asInt() == 1
            && value.path("correctTable").asBoolean(), Duration.ofMinutes(2));
    Files.writeString(target.run().evidence().resolve("market-data-capture-boundary.json"),
        capture.toPrettyString());
  }

  private void startWorkload(String kind, String name) throws Exception {
    createNamed(name);
    target.client().execute("", Duration.ofMinutes(11), "rollout", "status",
        kind + "/" + name, "--timeout=600s").checked();
  }

  private void configureInputs(KubernetesFixCredentials credentials,
      KubernetesGatewayAdmission admission, KubernetesQueryCredentials queryCredentials)
      throws Exception {
    final ObjectNode artifact = inputs.input().configMap();
    artifact.withObject("metadata").put("name", "matching-daily-artifact");
    target.create(artifact);
    final String matching = images.identities().get("simplematch-matching:" + settings.tag());
    target.create(KubernetesDocuments.data("ConfigMap", "matching-session-config", Map.of(
        "trading_session_id", settings.day() + "-regular", "trading_day", settings.day().toString(),
        "matching_image_digest", matching)));
    final String password = UUID.randomUUID().toString().replace("-", "");
    final String dsn = "postgres://simplematch:" + password + "@postgres:5432/simplematch";
    target.create(KubernetesDocuments.data("Secret", "simplematch-postgres-secrets", Map.of(
        "postgres_user", "simplematch", "postgres_password", password)));
    final var databaseOwners = new java.util.TreeSet<>(inputs.profile().javaServices());
    databaseOwners.add("simplematch-flyway");
    for (String owner : databaseOwners) {
      if ("marketdata-streamer".equals(owner)) {
        continue;
      }
      if ("quickfix-gateway".equals(owner)) {
        final var secret = credentials.gatewaySecret(dsn);
        final var data = secret.withObject("stringData");
        data.put("quickfix-gateway.properties",
            data.path("quickfix-gateway.properties").asText() + admission.properties());
        target.create(secret);
        target.create(credentials.tlsSecret());
      } else if ("query-service".equals(owner)) {
        target.create(KubernetesDocuments.data("Secret", "query-service-secrets",
            queryCredentials.secret(dsn)));
      } else {
        target.create(KubernetesDocuments.data(
            "Secret", owner + "-secrets", Map.of("postgres_dsn", dsn)));
      }
    }
  }

  private void publishOpenBarriers() throws Exception {
    final var artifact = inputs.input().artifact();
    target.create(KubernetesDocuments.data("ConfigMap", "matching-open-barrier-run", Map.of(
        "TRADING_DAY", settings.day().toString(), "TRADING_SESSION", settings.day() + "-regular",
        "ARTIFACT_SHA256", artifact.identity().contentSha256(),
        "ROUTING_VERSION", artifact.artifact().routingPolicy().algorithmVersion(),
        "MATCHING_IMAGE_DIGEST",
        images.identities().get("simplematch-matching:" + settings.tag()))));
    target.create(new ObjectMapper(new YAMLFactory()).readTree(settings.root().resolve(
        "deploy/k8s/verification/matching-open-barrier-job.yaml").toFile()));
    KubernetesJobs.awaitComplete(target.client(), "matching-open-barrier-fixture", target.run());
  }

  private void createNamed(String name) throws Exception {
    for (var document : inputs.profile().documents()) {
      if (name.equals(document.path("metadata").path("name").asText())
          && Set.of("Deployment", "StatefulSet", "Job").contains(document.path("kind").asText())) {
        target.create(document);
        return;
      }
    }
    throw new IllegalStateException("selected deployment resource is missing: " + name);
  }

}
