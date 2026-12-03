package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Checks current deployment inputs and the small set of required rejection paths. */
@Tag("manifest")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ManifestSchemaTest {
  private final Path root = Path.of(System.getProperty("verificationRepoRoot"));
  private ManifestSchemas schemas;

  @BeforeAll
  void preparePinnedInputs() throws Exception {
    schemas = ManifestSchemas.prepare(root);
  }

  @Test
  void localKustomizationRejectsDuplicateYamlKeys() {
    final var strict = YAMLFactory.builder()
        .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();
    assertDoesNotThrow(() -> new ObjectMapper(strict).readTree(
        root.resolve("deploy/k8s/overlays/local/kustomization.yaml").toFile()));
  }

  @ParameterizedTest
  @ValueSource(strings = {"local", "staging", "production"})
  void validatesSupportedOverlays(String profile) throws Exception {
    schemas.validate(schemas.render(profile));
  }

  @Test
  void rejectsRetiredTestDeploymentOverlay() {
    assertThrows(IllegalArgumentException.class, () -> schemas.render("test"));
  }

  @ParameterizedTest
  @CsvSource({
      "local, 1024, 1048576, 819201, 1000000, false",
      "staging, 4096, 2097152, 1500000, 4000000, true",
      "production, 4096, 2097152, 1500000, 4000000, true"
  })
  void rendersMatchingCapacityAndPodQosContract(String profile, int restingOrders,
      int outputCapacity, int pendingPublications, int distinctCommands, boolean guaranteed)
      throws Exception {
    final JsonNode pod = matchingPod(schemas.render(profile));
    final JsonNode matching = container(pod, "matching");
    final JsonNode status = container(pod, "runtime-status");

    assertEquals(Integer.toString(restingOrders), environment(matching,
        "MATCHING_MAX_RESTING_ORDERS_PER_INSTRUMENT"));
    assertEquals(Integer.toString(outputCapacity), environment(matching,
        "MATCHING_OUTPUT_CAPACITY"));
    assertEquals(Integer.toString(pendingPublications), environment(matching,
        "MATCHING_MAX_PENDING_PUBLICATIONS"));
    assertEquals(Integer.toString(distinctCommands), environment(matching,
        "MATCHING_MAX_DISTINCT_COMMANDS"));

    // Native Matching reserves two sides per book plus one event and one ring marker.
    final long maximumOutputEvents = ("local".equals(profile) ? 400L : 150L)
        * restingOrders * 2 + 1;
    assertTrue(outputCapacity >= maximumOutputEvents + 1,
        "output ring must cover the selected owner's worst-case burst and its marker");
    assertTrue(pendingPublications >= maximumOutputEvents,
        "pending publications must cover the selected owner's worst-case burst");
    assertEquals(1, Integer.bitCount(outputCapacity), "output ring capacity must be a power of two");
    // Local fills once; promotion templates reserve one fill, one cancel, and one refill.
    final long minimumDistinctCommands = "local".equals(profile) ? maximumOutputEvents
        : 3 * (maximumOutputEvents - 1) + 1;
    assertTrue(distinctCommands >= minimumDistinctCommands,
        "distinct command capacity must cover the profile's command envelope");
    assertEquals("local".equals(profile) ? "LOCAL_5_400" : "STANDARD_15_150",
        environment(matching, "MATCHING_TOPOLOGY_PROFILE"));
    if ("local".equals(profile)) {
      assertEquals("local", environment(matching, "MATCHING_ENVIRONMENT"));
      assertEquals("1024", environment(matching, "MATCHING_INPUT_CAPACITY"));
    }
    assertMatchingPodQos(pod, profile, guaranteed);
    if (guaranteed) {
      assertEquals("3", matching.path("resources").path("requests").path("cpu").asText());
      assertEquals("3", matching.path("resources").path("limits").path("cpu").asText());
      assertEquals("true", pod.path("nodeSelector")
          .path("simplematch.io/cpu-manager-static").asText());
      assertEquals("50m", status.path("resources").path("requests").path("cpu").asText());
      assertEquals("32Mi", status.path("resources").path("requests").path("memory").asText());
    } else {
      assertFalse(pod.path("nodeSelector").has("simplematch.io/cpu-manager-static"));
    }
  }

  @ParameterizedTest
  @CsvSource({"local, false", "staging, true", "production, true"})
  void matchingArtifactOciFallbackPreservesPodQos(String profile, boolean guaranteed)
      throws Exception {
    final JsonNode ordinaryPod = matchingPod(schemas.render(profile));
    assertTrue(ordinaryPod.path("initContainers").isMissingNode());
    final String renderedFallback = schemas.renderMatchingArtifactOciFallback(profile);
    schemas.validate(renderedFallback);
    final JsonNode pod = matchingPod(renderedFallback);
    assertEquals("market-reference", pod.path("volumes").get(0).path("name").asText());
    assertTrue(pod.path("volumes").get(0).has("emptyDir"));
    assertEquals(1, pod.path("initContainers").size());
    final JsonNode dataImage = pod.path("initContainers").get(0);
    assertEquals("artifact-data-image", dataImage.path("name").asText());
    assertEquals("market-reference", dataImage.path("volumeMounts").get(0)
        .path("name").asText());
    assertEquals("/work", dataImage.path("volumeMounts").get(0).path("mountPath").asText());
    assertMatchingPodQos(pod, profile + " OCI fallback", guaranteed);
  }

  @Test
  void matchingOpenBarrierJobUsesExplicitSelectedPartitionCount() throws Exception {
    final Path jobPath = root.resolve("deploy/k8s/verification/matching-open-barrier-job.yaml");
    final JsonNode job = new ObjectMapper(new YAMLFactory()).readTree(Files.readString(jobPath));
    final JsonNode args = job.at("/spec/template/spec/containers/0/args");
    assertEquals(List.of("kafka:9092", "matching.commands", "$(TRADING_DAY)",
        "$(TRADING_SESSION)", "$(ARTIFACT_SHA256)", "$(ROUTING_VERSION)",
        "$(MATCHING_IMAGE_DIGEST)", "$(PARTITION_COUNT)"),
        StreamSupport.stream(args.spliterator(), false).map(JsonNode::asText).toList());
  }

  @Test
  void localKraftProvisionsOnlyCriticalReplicatedTopicsWithFiveBusinessPartitions()
      throws Exception {
    final String rendered = schemas.render("local");
    final JsonNode kafka = resource(rendered, "StatefulSet", "kafka");
    assertEquals(3, kafka.path("spec").path("replicas").asInt());
    final JsonNode config = resource(rendered, "ConfigMap", "kafka-kraft-config");
    final String broker = config.path("data").path("broker-init.sh").asText();
    assertTrue(broker.contains("num.partitions=5"));
    assertTrue(broker.contains("default.replication.factor=3"));
    assertTrue(broker.contains("min.insync.replicas=2"));
    assertTrue(broker.contains("auto.create.topics.enable=false"));
    assertTrue(broker.contains("unclean.leader.election.enable=false"));
    assertTrue(broker.contains("offsets.topic.replication.factor=3"));
    assertTrue(broker.contains("transaction.state.log.replication.factor=3"));
    final String script = config.path("data").path("topic-provision.sh").asText();
    final String localSwitch = "case \"${SIMPLEMATCH_LOCAL_UNIFIED_MARKET_DATA:-false}\" in";
    assertTrue(script.contains(localSwitch));
    assertTrue(script.contains("true) ;;"));
    assertTrue(script.contains("false)"));
    assertEquals(List.of(
        "ensure_topic matching.commands 5 delete",
        "ensure_topic matching.events 5 delete",
        "ensure_topic account.lifecycle 5 delete",
        "ensure_topic simplematch-connect-configs 1 compact",
        "ensure_topic simplematch-connect-offsets 1 compact",
        "ensure_topic simplematch-connect-status 1 compact"),
        script.substring(0, script.indexOf(localSwitch)).lines().map(String::strip)
            .filter(line -> line.startsWith("ensure_topic ")).toList());
    for (String legacy : List.of(
        "ensure_topic marketdata.events 5 delete",
        "ensure_topic simplematch-market-data-connect-configs 1 compact",
        "ensure_topic simplematch-market-data-connect-offsets 1 compact",
        "ensure_topic simplematch-market-data-connect-status 1 compact")) {
      assertTrue(script.substring(
          script.indexOf("false)"), script.indexOf("\nesac", script.indexOf("false)")))
          .contains(legacy), legacy + " must remain Standard-only");
    }
    final JsonNode provisioning = resource(rendered, "Job", "kafka-topic-provisioning");
    final JsonNode env = provisioning.at("/spec/template/spec/containers/0/env");
    assertTrue(StreamSupport.stream(env.spliterator(), false).anyMatch(setting ->
        setting.path("name").asText().equals("SIMPLEMATCH_LOCAL_UNIFIED_MARKET_DATA")
            && setting.path("value").asText().equals("true")));
    assertTrue(script.contains("--replication-factor 3"));
    assertTrue(script.contains("--config retention.ms=2592000000"));
    assertTrue(script.contains("--config min.insync.replicas=2"));
    assertTrue(script.contains("[ \"$has_retention\" = true ]"));
    assertTrue(script.contains("[ \"$has_min_isr\" = true ]"));
  }

  @Test
  void localUnifiedMarketDataRetiresOnlyMarketDataApplicationAndCdcResources() throws Exception {
    final String rendered = schemas.render("local");
    final Set<String> retired = Set.of(
        "Deployment/redis", "Service/redis",
        "Deployment/market-data-projection", "Service/market-data-projection",
        "Deployment/marketdata-streamer", "Service/marketdata-streamer",
        "Job/marketdata-streamer-flyway", "ConfigMap/marketdata-streamer-config",
        "ServiceAccount/marketdata-streamer",
        "Deployment/market-data-connect", "Service/market-data-connect",
        "ConfigMap/market-data-projection-outbox-connector",
        "ConfigMap/simplematch-market-data-connect-config",
        "NetworkPolicy/simplematch-market-data-connect",
        "PodDisruptionBudget/market-data-projection",
        "PodDisruptionBudget/unified-market-data",
        "PodDisruptionBudget/query-service", "PodDisruptionBudget/risk-service",
        "PodDisruptionBudget/account-service", "PodDisruptionBudget/persistence");
    final var mapper = new ObjectMapper(new YAMLFactory());
    try (var parser = mapper.getFactory().createParser(rendered)) {
      while (parser.nextToken() != null) {
        final JsonNode resource = mapper.readTree(parser);
        if (resource != null) {
          final String id = resource.path("kind").asText() + "/"
              + resource.path("metadata").path("name").asText();
          assertFalse(retired.contains(id), "retired Local resource is still rendered: " + id);
        }
      }
    }
    final var unified = resource(rendered, "Deployment", "unified-market-data");
    assertEquals(1, unified.at("/spec/replicas").asInt());
    assertEquals("Recreate", unified.at("/spec/strategy/type").asText());
    assertEquals("simplematch/unified-market-data:local",
        unified.at("/spec/template/spec/containers/0/image").asText());
    final var criticalConnect = resource(rendered, "Deployment", "kafka-connect");
    assertEquals(2, criticalConnect.at("/spec/replicas").asInt());
    for (String name : List.of("query-service", "risk-service", "account-service",
        "persistence")) {
      final var deployment = resource(rendered, "Deployment", name);
      assertEquals(1, deployment.at("/spec/replicas").asInt(), name);
      assertEquals("Recreate", deployment.at("/spec/strategy/type").asText(), name);
    }
    assertEquals(50053, resource(rendered, "Service", "unified-market-data")
        .at("/spec/ports/0/port").asInt());
  }

  @Test
  void onlyLocalQueryExplicitlySelectsFiveOwnerArtifactTopology() throws Exception {
    final JsonNode local = resource(schemas.render("local"), "Deployment", "query-service")
        .at("/spec/template/spec");
    assertEquals("LOCAL_5_400", environment(container(local, "query-service"),
        "SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE"));
    for (String overlay : List.of("staging", "production")) {
      final JsonNode standard = resource(schemas.render(overlay), "Deployment", "query-service")
          .at("/spec/template/spec");
      assertFalse(StreamSupport.stream(container(standard, "query-service")
          .path("env").spliterator(), false).anyMatch(setting ->
              "SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE".equals(
                  setting.path("name").asText())));
    }
  }

  @Test
  void localKafkaBrokerAndCriticalConnectEnableNativeMemoryTrackingForVerification()
      throws Exception {
    final String rendered = schemas.render("local");
    final JsonNode broker = resource(rendered, "StatefulSet", "kafka")
        .at("/spec/template/spec");
    final JsonNode connect = resource(rendered, "Deployment", "kafka-connect")
        .at("/spec/template/spec");
    assertEquals("-XX:NativeMemoryTracking=summary",
        environment(container(broker, "kafka"), "KAFKA_OPTS"));
    assertEquals("-XX:NativeMemoryTracking=summary",
        environment(container(connect, "kafka-connect"), "KAFKA_OPTS"));
    for (String overlay : List.of("staging", "production")) {
      final String standard = schemas.render(overlay);
      assertThrows(IllegalArgumentException.class,
          () -> resource(standard, "StatefulSet", "kafka"));
      final JsonNode standardConnect = resource(standard, "Deployment", "kafka-connect")
          .at("/spec/template/spec");
      assertFalse(StreamSupport.stream(container(standardConnect, "kafka-connect")
          .path("env").spliterator(), false).anyMatch(setting ->
              "KAFKA_OPTS".equals(setting.path("name").asText())));
    }
  }

  @ParameterizedTest
  @CsvSource({"local, 5, LOCAL_5_400", "staging, 15, STANDARD_15_150",
      "production, 15, STANDARD_15_150"})
  void matchingTopologyAndSharedKafkaConfigurationUseTheSelectedProfile(
      String overlay, int partitions, String profile) throws Exception {
    final String rendered = schemas.render(overlay);
    assertEquals(partitions,
        resource(rendered, "StatefulSet", "matching").path("spec").path("replicas").asInt());
    final String config = resource(rendered, "ConfigMap", "simplematch-platform-config")
        .path("data").path("application.yaml").asText();
    final JsonNode app = new ObjectMapper(new YAMLFactory()).readTree(config).path("simplematch");
    assertEquals(partitions, app.at("/kafka/partitions/matching-commands").asInt());
    assertEquals(partitions, app.at("/kafka/partitions/matching-events").asInt());
    if ("local".equals(overlay)) {
      assertEquals(profile, app.at("/matching/topology-profile").asText());
    }
  }

  private static JsonNode resource(String manifest, String kind, String name) throws Exception {
    final var mapper = new ObjectMapper(new YAMLFactory());
    try (var parser = mapper.getFactory().createParser(manifest)) {
      while (parser.nextToken() != null) {
        final JsonNode node = mapper.readTree(parser);
        if (kind.equals(node.path("kind").asText())
            && name.equals(node.path("metadata").path("name").asText())) {
          return node;
        }
      }
    }
    throw new IllegalArgumentException("missing rendered resource: " + kind + "/" + name);
  }

  private static void assertMatchingPodQos(JsonNode pod, String profile, boolean guaranteed) {
    boolean allContainersGuaranteed = true;
    boolean anyResourceConfigured = false;
    int containerCount = 0;
    for (String group : List.of("containers", "initContainers")) {
      for (JsonNode candidate : pod.path(group)) {
        containerCount++;
        final JsonNode requests = candidate.path("resources").path("requests");
        final JsonNode limits = candidate.path("resources").path("limits");
        anyResourceConfigured |= requests.size() > 0 || limits.size() > 0;
        final boolean cpuMemorySet = requests.hasNonNull("cpu") && requests.hasNonNull("memory")
            && limits.hasNonNull("cpu") && limits.hasNonNull("memory");
        allContainersGuaranteed &= cpuMemorySet && requests.path("cpu").equals(limits.path("cpu"))
            && requests.path("memory").equals(limits.path("memory"));
      }
    }
    assertTrue(containerCount >= 2, "Matching Pod must specify at least two containers");
    assertTrue(anyResourceConfigured, "Matching Pod must specify a resource request or limit");
    assertEquals(guaranteed, allContainersGuaranteed, profile + " Matching Pod QoS contract");
  }

  private static JsonNode matchingPod(String manifest) throws Exception {
    final var mapper = new ObjectMapper(new YAMLFactory());
    try (var parser = mapper.getFactory().createParser(manifest)) {
      while (parser.nextToken() != null) {
        final JsonNode resource = mapper.readTree(parser);
        if (resource != null && "StatefulSet".equals(resource.path("kind").asText())
            && "matching".equals(resource.path("metadata").path("name").asText())) {
          return resource.path("spec").path("template").path("spec");
        }
      }
    }
    throw new IllegalArgumentException("rendered manifest lacks StatefulSet/matching");
  }

  private static JsonNode container(JsonNode pod, String name) {
    return StreamSupport.stream(pod.path("containers").spliterator(), false)
        .filter(candidate -> name.equals(candidate.path("name").asText()))
        .findFirst().orElseThrow(() -> new IllegalArgumentException("missing container: " + name));
  }

  private static String environment(JsonNode container, String name) {
    return StreamSupport.stream(container.path("env").spliterator(), false)
        .filter(candidate -> name.equals(candidate.path("name").asText()))
        .map(candidate -> candidate.path("value").asText())
        .findFirst().orElseThrow(() -> new IllegalArgumentException("missing env: " + name));
  }

  @TestFactory
  Stream<DynamicTest> validatesVerificationWorkloads() throws Exception {
    try (var files = Files.list(root.resolve("deploy/k8s/verification"))) {
      final var manifests = files.filter(path -> path.toString().endsWith(".yaml")).sorted().toList();
      assertFalse(manifests.isEmpty());
      return manifests.stream().map(path -> DynamicTest.dynamicTest(path.getFileName().toString(),
          () -> schemas.validate(Files.readString(path))));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "apiVersion: v1\nkind: Service\nmetadata: {name: invalid}\nspec: {ports: [{port: invalid}]}",
      "apiVersion: example.invalid/v1\nkind: UnknownResource\nmetadata: {name: missing-schema}",
      ""
  })
  void propagatesSchemaFailuresMissingSchemasAndEmptyInput(String manifest) {
    assertThrows(IllegalArgumentException.class, () -> schemas.validate(manifest));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      """
      apiVersion: apps/v1
      kind: Deployment
      metadata: {name: unobserved-workload}
      spec:
        selector: {matchLabels: {app: example}}
        template:
          metadata: {labels: {app: example}}
          spec: {containers: [{name: app, image: example:v1}]}
      """
  })
  void rejectsCoreWorkloadOmissionsThatTheSchemaAccepts(String manifest) {
    final var failure = assertThrows(IllegalArgumentException.class, () -> schemas.validate(manifest));
    assertTrue(failure.getMessage().contains("requires startup and readiness probes"));
  }
}
