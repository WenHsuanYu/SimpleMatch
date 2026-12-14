package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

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
    final ObjectNode riskSecret = configureInputs(credentials, admission, queryCredentials);
    for (String name : java.util.List.of("postgres", "kafka")) {
      createNamed(name);
    }
    target.client().waitFor("jsonpath={.status.readyReplicas}=3", "statefulset/kafka");
    target.client().waitFor("jsonpath={.status.readyReplicas}=1", "statefulset/postgres");
    memory.sample("platform-ready");
    final var postgres = new KubernetesPostgres(target);
    final String database = LocalPostgresIdentity.database(target.run().runId());
    final String identifier = postgres.execute(
        "SELECT system_identifier::text FROM pg_control_system()", Map.of()).trim();
    if (!identifier.matches("[0-9]{10,20}")
        || !database.equals(postgres.execute("SELECT current_database()", Map.of()).trim())
        || !database.equals(postgres.execute(
            "SELECT current_setting('cluster_name')", Map.of()).trim())) {
      throw new IllegalStateException("Disposable PostgreSQL run identity did not converge");
    }
    target.create(KubernetesDocuments.data("ConfigMap", "postgres-run-identity", Map.of(
        "run_id", target.run().runId(), "database", database,
        "system_identifier", identifier,
        "SIMPLEMATCH_BOOTSTRAP_RUN_ID", target.run().runId(),
        "SIMPLEMATCH_BOOTSTRAP_DATABASE", database,
        "SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER", identifier,
        "SIMPLEMATCH_POSTGRES_JDBC_URL", "jdbc:postgresql://postgres:5432/" + database)));
    completeJob("postgres-bootstrap");
    final var jobs = new ArrayList<>(inputs.profile().migrationJobs());
    for (String name : jobs) {
      completeJob(name);
    }
    completeJob("postgres-publications");
    completeJob("postgres-publication-readiness");
    completeJob("kafka-topic-provisioning");
    recordFreshBusinessTopics();
    publishOpenBarriers();
    memory.sample("open-barriers-published");
    configureUnifiedSource();
    KindHealth.requireStable(target.client(), target.run().evidence(), "after-bootstrap");
    startBusinessServices();
    if (inputs.profile().runsMatching()) {
      new KubernetesRiskCredentialDenial(target).verifyAndRestore(riskSecret);
      memory.sample("risk-credential-recovered");
      KindHealth.requireStable(target.client(), target.run().evidence(),
          "after-risk-credential-recovery");
    }
  }

  private void configureUnifiedSource() throws Exception {
    if (!inputs.profile().javaServices().contains("unified-market-data")) {
      return;
    }
    final var artifact = inputs.input().artifact();
    target.create(KubernetesDocuments.data("ConfigMap",
        "unified-market-data-source-config", Map.of(
            "generation_id", UUID.randomUUID().toString(),
            "market_reference_sha256", artifact.identity().contentSha256(),
            "routing_algorithm_version",
            artifact.artifact().metadata().routingAlgorithmVersion())));
    KubernetesUnifiedTlsCredentials.provision(target);
  }

  private void completeJob(String name) throws Exception {
    createNamed(name);
    KubernetesJobs.awaitComplete(target.client(), name, target.run());
    memory.sample("completed-" + name);
  }

  /** Retains native Broker identity and physical offsets before any journal writer starts. */
  private void recordFreshBusinessTopics() throws Exception {
    for (String topic : List.of("matching.commands", "matching.events", "account.lifecycle")) {
      final var evidence = target.run().evidence();
      final String description = describeTopic(target, topic);
      Files.writeString(evidence.resolve("fresh-" + topic + "-description.log"), description,
          java.nio.file.StandardOpenOption.CREATE_NEW);
      durableTopicId(topic, description);
      final var offsets = target.client().run("", "exec", "kafka-0", "-c", "kafka", "--",
          "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092",
          "--topic", topic, "--time", "-1");
      Files.writeString(evidence.resolve("fresh-" + topic + "-physical-ends.log"), offsets,
          java.nio.file.StandardOpenOption.CREATE_NEW);
      final var expected = java.util.stream.IntStream
          .range(0, settings.topologyProfile().partitionCount())
          .mapToObj(partition -> topic + ":" + partition + ":0").toList();
      if (!expected.equals(offsets.lines().filter(line -> !line.isBlank()).sorted().toList())) {
        throw new IllegalStateException("Fresh Broker topic is not physically empty: " + topic);
      }
    }
  }

  static void requireBusinessTopicsUnchanged(KubernetesScenarioTarget target, String phase)
      throws Exception {
    final var evidence = target.run().evidence();
    for (String topic : List.of("matching.commands", "matching.events", "account.lifecycle")) {
      final String initial = Files.readString(
          evidence.resolve("fresh-" + topic + "-description.log"));
      final String current = describeTopic(target, topic);
      Files.writeString(evidence.resolve(phase + "-" + topic + "-description.log"), current,
          java.nio.file.StandardOpenOption.CREATE_NEW);
      if (!durableTopicId(topic, initial).equals(durableTopicId(topic, current))) {
        throw new IllegalStateException("Run-owned Kafka topic instance changed: " + topic);
      }
    }
  }

  private static String describeTopic(KubernetesScenarioTarget target, String topic)
      throws Exception {
    return target.client().run("", "exec", "kafka-0", "-c", "kafka", "--",
        "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
        "--describe", "--topic", topic);
  }

  private static String durableTopicId(String topic, String description) {
    final var header = Pattern.compile("(?m)^Topic: " + Pattern.quote(topic)
        + "\\tTopicId: ([A-Za-z0-9_-]{22})\\tPartitionCount: 5\\tReplicationFactor: 3"
        + "\\tConfigs: ([^\\r\\n]+)$").matcher(description);
    if (!header.find() || !List.of(header.group(2).split(",")).contains("min.insync.replicas=2")) {
      throw new IllegalStateException("Missing Broker topic identity or durability: " + topic);
    }
    final String id = header.group(1);
    if (header.find()) {
      throw new IllegalStateException("Duplicate Broker topic description: " + topic);
    }
    return id;
  }

  static void requireSourceIdentityAndCredentials(KubernetesProfile profile) {
    requireDatabaseBootstrap(profile);
  }

  static void requireDatabaseBootstrap(KubernetesProfile profile) {
    for (String name : Set.of("postgres-bootstrap", "postgres-publications",
        "postgres-publication-readiness")) {
      final long jobs = profile.documents().stream().filter(document ->
          "Job".equals(document.path("kind").asText())
              && name.equals(document.at("/metadata/name").asText())).count();
      if (jobs != 1) {
        throw new IllegalStateException("Missing or duplicate owned PostgreSQL initialization Job");
      }
    }
    for (String name : profile.migrationJobs()) {
      final var job = profile.documents().stream().filter(document ->
          "Job".equals(document.path("kind").asText())
              && name.equals(document.at("/metadata/name").asText()))
          .findFirst().orElseThrow(() -> new IllegalStateException(
              "Local PostgreSQL bootstrap is incomplete (#285): missing owner Flyway Job"));
      final var pod = job.at("/spec/template/spec");
      if (pod.path("containers").size() != 1) {
        throw new IllegalStateException("Owner Flyway Job must have one migrator container");
      }
      final var container = pod.at("/containers/0");
      final String owner = name.substring(0, name.length() - "-flyway".length());
      boolean identity = false;
      boolean credentials = false;
      for (var source : container.path("envFrom")) {
        identity |= "postgres-run-identity".equals(
            source.at("/configMapRef/name").asText());
        credentials |= (owner + "-owner-migration-secrets").equals(
            source.at("/secretRef/name").asText());
      }
      if (!identity || !credentials || !container.path("env").isArray()) {
        throw new IllegalStateException("Owner Flyway Job lacks run identity or dedicated logins");
      }
      for (var variable : container.path("env")) {
        if ("SIMPLEMATCH_POSTGRES_DSN".equals(variable.path("name").asText())) {
          throw new IllegalStateException("Owner Flyway Job retains legacy administrator DSN");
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

  private ObjectNode configureInputs(KubernetesFixCredentials credentials,
      KubernetesGatewayAdmission admission, KubernetesQueryCredentials queryCredentials)
      throws Exception {
    final String database = LocalPostgresIdentity.database(target.run().runId());
    target.create(KubernetesDocuments.data("ConfigMap", "postgres-run-config",
        Map.of("database", database)));
    final ObjectNode artifact = inputs.input().configMap();
    artifact.withObject("metadata").put("name", "matching-daily-artifact");
    target.create(artifact);
    final String matching = images.identities().get("simplematch-matching:" + settings.tag());
    target.create(KubernetesDocuments.data("ConfigMap", "matching-session-config", Map.of(
        "trading_session_id", settings.day() + "-regular", "trading_day", settings.day().toString(),
        "matching_image_digest", matching)));
    final var access = new KubernetesPostgresCredentials(database);
    access.createSecrets(target);
    ObjectNode riskSecret = null;
    for (Owner owner : Owner.values()) {
      if (!inputs.profile().javaServices().contains(owner.serviceId())) {
        continue;
      }
      final String dsn = access.runtimeDsn(owner);
      if (owner == Owner.QUICKFIX) {
        final var secret = credentials.gatewaySecret(dsn);
        final var data = secret.withObject("stringData");
        data.put("quickfix-gateway.properties",
            data.path("quickfix-gateway.properties").asText() + admission.properties());
        target.create(secret);
        target.create(credentials.tlsSecret());
      } else if (owner == Owner.QUERY) {
        target.create(KubernetesDocuments.data("Secret", "query-service-secrets",
            queryCredentials.secret(dsn)));
      } else {
        final var secret = KubernetesDocuments.data(
            "Secret", owner.serviceId() + "-secrets", Map.of("postgres_dsn", dsn));
        target.create(secret);
        if (owner == Owner.RISK) {
          riskSecret = secret;
        }
      }
    }
    return Objects.requireNonNull(riskSecret, "Risk runtime credential must be generated");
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
