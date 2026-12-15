package com.simplematch.tools.kubernetes;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeoutException;

/** Deploys canonical business dependencies in their explicit migration/topic/barrier order. */
final class KubernetesBackendDeployment {
  private final KubernetesSettings settings;
  private final KubernetesPrerequisites inputs;
  private final KubernetesImages images;
  private final KubernetesScenarioTarget target;
  private final String controlPlaneIp;

  KubernetesBackendDeployment(KubernetesSettings settings, KubernetesPrerequisites inputs,
      KubernetesImages images, KubernetesScenarioTarget target, String controlPlaneIp) {
    this.settings = settings;
    this.inputs = inputs;
    this.images = images;
    this.target = target;
    this.controlPlaneIp = controlPlaneIp;
  }

  ObjectNode start(KubernetesFixCredentials credentials, KubernetesGatewayAdmission admission,
      KubernetesQueryCredentials queryCredentials)
      throws Exception {
    if (inputs.profile().runsMatching()
        && (credentials == null || admission == null || queryCredentials == null)) {
      throw new IllegalArgumentException("public FIX deployment requires run-owned access");
    }
    final var logger = System.getLogger(KubernetesBackendDeployment.class.getName());
    final long bootstrapStarted = System.nanoTime();
    createInfrastructure();
    createDiagnostics();
    final ObjectNode riskSecret = configureInputs(credentials, admission, queryCredentials);
    for (String name : List.of("postgres", "kafka")) {
      createNamed(name);
    }
    target.client().waitFor("jsonpath={.status.readyReplicas}=3", "statefulset/kafka");
    final boolean full = inputs.profile().runsMatching();
    final long kafkaProvisionStarted = System.nanoTime();
    if (full) {
      // Kafka topic provisioning has no PostgreSQL dependency.
      createNamed("kafka-topic-provisioning");
    }
    target.client().waitFor("jsonpath={.status.readyReplicas}=1", "statefulset/postgres");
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
        "FLYWAY_PLACEHOLDERS_DATABASE", database,
        "FLYWAY_PLACEHOLDERS_SYSTEMIDENTIFIER", identifier)));
    completeJob("postgres-bootstrap");
    final var migrations = inputs.profile().migrationJobs();
    if (full) {
      // Each migrator owns its own schema, role and Flyway history.
      final long started = System.nanoTime();
      target.createAll(migrations.stream().map(this::namedDocument).toList());
      for (String name : migrations) {
        KubernetesJobs.awaitComplete(target.client(), name, target.run());
      }
      logger.log(System.Logger.Level.INFO, "Owner migrations (overlapped): {0} ms",
          Duration.ofNanos(System.nanoTime() - started).toMillis());
    } else {
      for (String name : migrations) {
        completeJob(name);
      }
    }
    completeJob("postgres-publications");
    completeJob("postgres-publication-readiness");
    if (full) {
      awaitJob("kafka-topic-provisioning", kafkaProvisionStarted);
    } else {
      completeJob("kafka-topic-provisioning");
    }
    requireFreshBusinessTopics();
    publishOpenBarriers();
    configureUnifiedSource();
    logger.log(System.Logger.Level.INFO, "Dependency bootstrap: {0} ms",
        Duration.ofNanos(System.nanoTime() - bootstrapStarted).toMillis());
    final long startupStarted = System.nanoTime();
    startBusinessServices();
    logger.log(System.Logger.Level.INFO, "Application startup: {0} ms",
        Duration.ofNanos(System.nanoTime() - startupStarted).toMillis());
    return riskSecret;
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
    final long started = System.nanoTime();
    createNamed(name);
    awaitJob(name, started);
  }

  private void awaitJob(String name, long started) throws Exception {
    KubernetesJobs.awaitComplete(target.client(), name, target.run());
    System.getLogger(KubernetesBackendDeployment.class.getName()).log(
        System.Logger.Level.INFO, "Bootstrap Job {0} (create to observation): {1} ms",
        name, Duration.ofNanos(System.nanoTime() - started).toMillis());
  }

  /** Verifies the physical empty baseline before any journal writer starts. */
  private void requireFreshBusinessTopics() throws Exception {
    for (String topic : List.of("matching.commands", "matching.events", "account.lifecycle")) {
      final var evidence = target.run().evidence();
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
      for (var source : container.path("envFrom")) {
        identity |= "postgres-run-identity".equals(
            source.at("/configMapRef/name").asText());
      }
      final var credentials = new HashSet<String>();
      for (var variable : container.path("env")) {
        final String key = variable.path("name").asText();
        if ("SIMPLEMATCH_POSTGRES_DSN".equals(key)) {
          throw new IllegalStateException("Owner Flyway Job retains legacy administrator DSN");
        }
        final var reference = variable.at("/valueFrom/secretKeyRef");
        if ((owner + "-owner-migration-secrets").equals(reference.path("name").asText())
            && key.equals(reference.path("key").asText())) {
          credentials.add(key);
        }
      }
      if (!identity || !credentials.equals(Set.of("FLYWAY_URL", "FLYWAY_PASSWORD"))) {
        throw new IllegalStateException("Owner Flyway Job lacks run identity or dedicated logins");
      }
    }
  }

  private void createInfrastructure() throws Exception {
    final var infrastructure = new ArrayList<JsonNode>();
    for (var document : inputs.profile().documents()) {
      if (KubernetesProfile.isObservabilityResource(document)
          || Set.of("Deployment", "StatefulSet", "Job").contains(document.path("kind").asText())) {
        continue;
      }
      if ("NetworkPolicy".equals(document.path("kind").asText())
          && "simplematch-java-services-kubernetes-api".equals(
              document.path("metadata").path("name").asText())) {
        infrastructure.add(KindApiEgress.bind(document, controlPlaneIp));
      } else {
        infrastructure.add(document);
      }
    }
    target.createAll(infrastructure);
  }

  private void createDiagnostics() throws Exception {
    // Create configuration and network policies before any diagnostic workload.
    // A failed diagnostic creation must not prevent the business scenario.
    final var diagnostics = inputs.profile().documents().stream()
        .filter(KubernetesProfile::isObservabilityResource)
        .sorted(java.util.Comparator.comparing(document ->
            "Deployment".equals(document.path("kind").asText())))
        .toList();
    for (var document : diagnostics) {
      try {
        target.create(document);
      } catch (IOException | TimeoutException unavailable) {
        if (Thread.currentThread().isInterrupted()) {
          throw unavailable;
        }
        System.getLogger(KubernetesBackendDeployment.class.getName()).log(
            System.Logger.Level.WARNING, "Diagnostic creation failed: "
                + document.at("/metadata/name").asText() + ": "
                + DiagnosticText.redact(unavailable.getMessage()));
        return;
      }
    }
  }

  private void startBusinessServices() throws Exception {
    for (String name : List.of("account-service", "risk-service", "persistence")) {
      if (inputs.profile().javaServices().contains(name)) {
        startWorkload("deployment", name);
      }
    }
    startWorkload("deployment", "kafka-connect");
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
    final long started = System.nanoTime();
    createNamed(name);
    target.client().execute("", Duration.ofMinutes(11), "rollout", "status",
        kind + "/" + name, "--timeout=600s").checked();
    System.getLogger(KubernetesBackendDeployment.class.getName()).log(
        System.Logger.Level.INFO, "Workload {0}: {1} ms",
        name, Duration.ofNanos(System.nanoTime() - started).toMillis());
  }

  private ObjectNode configureInputs(KubernetesFixCredentials credentials,
      KubernetesGatewayAdmission admission, KubernetesQueryCredentials queryCredentials)
      throws Exception {
    final String database = LocalPostgresIdentity.database(target.run().runId());
    target.create(KubernetesDocuments.data("ConfigMap", "postgres-run-config",
        Map.of("database", database)));
    final String matching = images.matchingDigest();
    target.create(KubernetesDocuments.data("ConfigMap", "matching-session-config", Map.of(
        "trading_session_id", settings.day() + "-regular", "trading_day", settings.day().toString(),
        "market_reference_sha256", inputs.input().artifact().identity().contentSha256(),
        "matching_image_digest", matching)));
    final var access = new KubernetesPostgresCredentials(database);
    access.createSecrets(target);
    ObjectNode riskSecret = null;
    for (Principal runtime : Principal.values()) {
      final String service = KubernetesPostgresCredentials.serviceId(runtime);
      if (!runtime.name().endsWith("_RUNTIME")
          || !inputs.profile().javaServices().contains(service)) {
        continue;
      }
      final String dsn = access.runtimeDsn(runtime);
      if (runtime == Principal.QUICKFIX_RUNTIME) {
        final var secret = credentials.gatewaySecret(dsn);
        final var data = secret.withObject("stringData");
        data.put("quickfix-gateway.properties",
            data.path("quickfix-gateway.properties").asText() + admission.properties());
        target.create(secret);
        target.create(credentials.tlsSecret());
      } else if (runtime == Principal.QUERY_RUNTIME) {
        target.create(KubernetesDocuments.data("Secret", "query-service-secrets",
            queryCredentials.secret(dsn)));
      } else {
        final var secret = KubernetesDocuments.data(
            "Secret", service + "-secrets", Map.of("postgres_dsn", dsn));
        target.create(secret);
        if (runtime == Principal.RISK_RUNTIME) {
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
        images.matchingDigest())));
    target.create(new ObjectMapper(new YAMLFactory()).readTree(settings.root().resolve(
        "deploy/k8s/verification/matching-open-barrier-job.yaml").toFile()));
    KubernetesJobs.awaitComplete(target.client(), "matching-open-barrier-fixture", target.run());
  }

  private void createNamed(String name) throws Exception {
    target.create(namedDocument(name));
  }

  private JsonNode namedDocument(String name) {
    for (var document : inputs.profile().documents()) {
      if (name.equals(document.path("metadata").path("name").asText())
          && Set.of("Deployment", "StatefulSet", "Job").contains(document.path("kind").asText())) {
        return document;
      }
    }
    throw new IllegalStateException("selected deployment resource is missing: " + name);
  }

}
