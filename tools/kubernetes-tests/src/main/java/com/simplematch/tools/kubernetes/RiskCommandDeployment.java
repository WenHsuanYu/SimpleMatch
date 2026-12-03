package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/** Deploys canonical business dependencies in their explicit migration/topic/barrier order. */
final class RiskCommandDeployment {
  @FunctionalInterface
  interface MemoryPhaseObserver {
    void sample(String phase) throws Exception;
  }

  private final KubernetesSettings settings;
  private final KubernetesPrerequisites inputs;
  private final KubernetesImages images;
  private final KubernetesScenarioTarget target;
  private final String controlPlaneIp;
  private final MemoryPhaseObserver memory;

  RiskCommandDeployment(KubernetesSettings settings, KubernetesPrerequisites inputs,
      KubernetesImages images, KubernetesScenarioTarget target, String controlPlaneIp,
      MemoryPhaseObserver memory) {
    this.settings = settings;
    this.inputs = inputs;
    this.images = images;
    this.target = target;
    this.controlPlaneIp = controlPlaneIp;
    this.memory = Objects.requireNonNull(memory, "Local memory observer selection is required");
  }

  void start() throws Exception {
    start(null, null, null);
  }

  void start(KubernetesFixCredentials credentials, KubernetesGatewayAdmission admission,
      KubernetesQueryCredentials queryCredentials)
      throws Exception {
    requireSourceIdentityAndCredentials(inputs.profile());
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
    memory.sample("platform-ready");
    final var jobs = new ArrayList<>(inputs.profile().migrationJobs());
    jobs.add("kafka-topic-provisioning");
    for (String name : jobs) {
      createNamed(name);
      KubernetesJobs.awaitComplete(target.client(), name, target.run());
      memory.sample("completed-" + name);
    }
    if (inputs.profile().javaServices().contains("risk-service")) {
      createNamed("risk-service-runtime-credentials");
      KubernetesJobs.awaitComplete(
          target.client(), "risk-service-runtime-credentials", target.run());
      memory.sample("completed-risk-service-runtime-credentials");
    }
    publishOpenBarriers();
    memory.sample("open-barriers-published");
    KindHealth.requireStable(target.client(), target.run().evidence(), "after-bootstrap");
    startBusinessServices();
  }

  /**
   * The legacy fixture grants one PostgreSQL owner DSN to every selected Java workload.
   * Reject the UMD successor before any Kubernetes or database resource is created.
   */
  static void requireSourceIdentityAndCredentials(KubernetesProfile profile) {
    if (profile.javaServices().contains("unified-market-data")) {
      throw new IllegalStateException(
          "Unified Market Data Local verification requires dedicated runtime/migrator "
              + "PostgreSQL identities, mTLS and pinned source generation; refusing the "
              + "legacy shared database credentials before deployment");
    }
    requireDatabaseBootstrap(profile);
  }

  static void requireDatabaseBootstrap(KubernetesProfile profile) {
    if (profile.documents().stream().anyMatch(document ->
        "Job".equals(document.path("kind").asText())
            && "risk-service-runtime-credentials".equals(
                document.at("/metadata/name").asText()))) {
      throw new IllegalStateException(
          "Local PostgreSQL bootstrap is incomplete (#285): risk-service-runtime-credentials "
              + "assumes a role created by the retired Risk V17 migration. "
              + "Require attested per-owner bootstrap, migration and grants before deployment.");
    }
    for (String name : profile.migrationJobs()) {
      final var job = profile.documents().stream().filter(document ->
          "Job".equals(document.path("kind").asText())
              && name.equals(document.at("/metadata/name").asText()))
          .findFirst().orElseThrow(() -> new IllegalStateException(
              "Local PostgreSQL bootstrap is incomplete (#285): missing owner Flyway Job"));
      for (var container : job.at("/spec/template/spec/containers")) {
        for (var environment : container.path("env")) {
          if ("SIMPLEMATCH_POSTGRES_DSN".equals(environment.path("name").asText())
              && "simplematch-flyway-secrets".equals(
                  environment.at("/valueFrom/secretKeyRef/name").asText())) {
            throw new IllegalStateException(
                "Local PostgreSQL bootstrap is incomplete (#285): owner Flyway Jobs "
                    + "still use shared privileged PostgreSQL credentials");
          }
        }
      }
    }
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
    if (inputs.profile().javaServices().contains("unified-market-data")) {
      startWorkload("deployment", "unified-market-data");
    }
  }

  private void startWorkload(String kind, String name) throws Exception {
    createNamed(name);
    target.client().execute("", Duration.ofMinutes(11), "rollout", "status",
        kind + "/" + name, "--timeout=600s").checked();
    memory.sample("ready-" + name);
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
    final String riskPassword = UUID.randomUUID().toString().replace("-", "");
    final String riskDsn = "postgres://risk_service_runtime:" + riskPassword
        + "@postgres:5432/simplematch";
    target.create(KubernetesDocuments.data("Secret", "simplematch-postgres-secrets", Map.of(
        "postgres_user", "simplematch", "postgres_password", password)));
    final var databaseOwners = new TreeSet<>(inputs.profile().javaServices());
    databaseOwners.add("simplematch-flyway");
    for (String owner : databaseOwners) {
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
      } else if ("unified-market-data".equals(owner)) {
        target.create(KubernetesDocuments.data("Secret", "market-data-projection-secrets",
            Map.of("postgres_dsn", dsn)));
      } else if ("risk-service".equals(owner)) {
        target.create(KubernetesDocuments.data("Secret", "risk-service-secrets",
            Map.of("postgres_dsn", riskDsn, "runtime_password", riskPassword)));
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
        "PARTITION_COUNT", Integer.toString(settings.topologyProfile().partitionCount()),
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
