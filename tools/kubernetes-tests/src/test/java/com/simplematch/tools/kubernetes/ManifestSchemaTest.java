package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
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

  @Test
  void validatesLocalOverlay() throws Exception {
    schemas.validate(schemas.render("local"));
  }

  @Test
  void canonicalMatchingResourcesExposeOnlyTheFiveActiveOwners() throws Exception {
    final var yaml = new ObjectMapper(new YAMLFactory());
    final var statefulSet = yaml.readTree(root.resolve("deploy/k8s/matching-statefulset.yaml")
        .toFile());
    assertEquals(5, statefulSet.path("spec").path("replicas").asInt());
    final JsonNode matching = container(statefulSet.at("/spec/template/spec"), "matching");
    assertEquals("LOCAL_5_400", environment(matching, "MATCHING_TOPOLOGY_PROFILE"));
    assertEquals("1024", environment(matching, "MATCHING_INPUT_CAPACITY"));
    assertEquals("1024", environment(matching, "MATCHING_MAX_RESTING_ORDERS_PER_INSTRUMENT"));
    assertEquals("1048576", environment(matching, "MATCHING_OUTPUT_CAPACITY"));
    assertEquals("819201", environment(matching, "MATCHING_MAX_PENDING_PUBLICATIONS"));
    assertEquals("1000000", environment(matching, "MATCHING_MAX_DISTINCT_COMMANDS"));

    final var expected = List.of("matching-partition-00", "matching-partition-01",
        "matching-partition-02", "matching-partition-03", "matching-partition-04");
    final var leaseNames = new ArrayList<String>();
    final Path leasePath = root.resolve("deploy/k8s/matching-partition-leases.yaml");
    try (var input = Files.newInputStream(leasePath);
        var entries = yaml.readerFor(JsonNode.class).<JsonNode>readValues(input)) {
      while (entries.hasNextValue()) {
        leaseNames.add(entries.nextValue().path("metadata").path("name").asText());
      }
    }
    assertEquals(expected, leaseNames);

    final var allowedLeases = new ArrayList<String>();
    try (var input = Files.newInputStream(root.resolve("deploy/k8s/matching-lease-rbac.yaml"));
        var entries = yaml.readerFor(JsonNode.class).<JsonNode>readValues(input)) {
      while (entries.hasNextValue()) {
        final var entry = entries.nextValue();
        if ("Role".equals(entry.path("kind").asText())) {
          entry.path("rules").get(0).path("resourceNames")
              .forEach(name -> allowedLeases.add(name.asText()));
        }
      }
    }
    assertEquals(expected, allowedLeases);
    assertEquals(expected, renderedMatchingLeases(schemas.render("local")));
  }

  private static List<String> renderedMatchingLeases(String rendered) throws Exception {
    final var names = new ArrayList<String>();
    final var mapper = new ObjectMapper(new YAMLFactory());
    try (var parser = mapper.getFactory().createParser(rendered)) {
      while (parser.nextToken() != null) {
        final JsonNode document = mapper.readTree(parser);
        if ("Lease".equals(document.path("kind").asText())) {
          names.add(document.path("metadata").path("name").asText());
        }
      }
    }
    return names.stream().sorted().toList();
  }

  @ParameterizedTest
  @ValueSource(strings = {"test", "staging", "production"})
  void rejectsNonLocalVerificationProfiles(String profile) {
    assertThrows(IllegalArgumentException.class, () -> schemas.render(profile));
  }

  @Test
  void rendersLocalMatchingCapacityAndPodQosContract() throws Exception {
    final JsonNode pod = matchingPod(schemas.render("local"));
    final JsonNode matching = container(pod, "matching");
    final int restingOrders = Integer.parseInt(
        environment(matching, "MATCHING_MAX_RESTING_ORDERS_PER_INSTRUMENT"));
    final int outputCapacity = Integer.parseInt(environment(matching, "MATCHING_OUTPUT_CAPACITY"));
    final int pendingPublications = Integer.parseInt(
        environment(matching, "MATCHING_MAX_PENDING_PUBLICATIONS"));
    final int distinctCommands = Integer.parseInt(
        environment(matching, "MATCHING_MAX_DISTINCT_COMMANDS"));
    assertEquals(1_024, restingOrders);
    assertEquals(1_048_576, outputCapacity);
    assertEquals(819_201, pendingPublications);
    assertEquals(1_000_000, distinctCommands);

    // Native Matching reserves two sides per book plus one event and one ring marker.
    final long maximumOutputEvents = 400L * restingOrders * 2 + 1;
    assertTrue(outputCapacity >= maximumOutputEvents + 1,
        "output ring must cover the selected owner's worst-case burst and its marker");
    assertTrue(pendingPublications >= maximumOutputEvents,
        "pending publications must cover the selected owner's worst-case burst");
    assertEquals(
        1, Integer.bitCount(outputCapacity), "output ring capacity must be a power of two");
    assertTrue(distinctCommands >= maximumOutputEvents,
        "distinct command capacity must cover the Local fill-once command envelope");
    assertEquals("LOCAL_5_400", environment(matching, "MATCHING_TOPOLOGY_PROFILE"));
    assertEquals("local", environment(matching, "MATCHING_ENVIRONMENT"));
    assertEquals("1024", environment(matching, "MATCHING_INPUT_CAPACITY"));
    assertLocalMatchingPodQos(pod);
    assertFalse(pod.path("nodeSelector").has("simplematch.io/cpu-manager-static"));
  }

  @Test
  void localArtifactOciDeliveryPreservesPodQos() throws Exception {
    final String rendered = schemas.render("local");
    schemas.validate(rendered);
    final JsonNode pod = matchingPod(rendered);
    final String matchingImage = requireArtifactDataImage(pod, "matching");
    for (String name : List.of("risk-service", "query-service")) {
      final var servicePod = resource(rendered, "Deployment", name)
          .at("/spec/template/spec");
      assertEquals(matchingImage, requireArtifactDataImage(servicePod, name));
    }
    final String verifier = schemas.renderDirectory(
        root.resolve("deploy/k8s/overlays/risk-verifier-oci-artifact"));
    schemas.validate(verifier);
    final var verifierPod = resource(verifier, "Job", "risk-matching-e2e-verifier")
        .at("/spec/template/spec");
    assertEquals(matchingImage, requireArtifactDataImage(verifierPod, "verifier"));
    assertLocalMatchingPodQos(pod);
  }

  private static String requireArtifactDataImage(JsonNode pod, String application) {
    final var volume = StreamSupport.stream(pod.path("volumes").spliterator(), false)
        .filter(item -> "market-reference".equals(item.path("name").asText()))
        .findFirst().orElseThrow();
    assertTrue(volume.has("emptyDir"));
    assertFalse(volume.has("configMap"));
    final var init = StreamSupport.stream(pod.path("initContainers").spliterator(), false)
        .filter(item -> "artifact-data-image".equals(item.path("name").asText()))
        .findFirst().orElseThrow();
    assertTrue(init.path("image").asText().matches(".+@sha256:[0-9a-f]{64}"));
    assertEquals("market-reference", init.path("volumeMounts").get(0).path("name").asText());
    assertEquals("/work", init.path("volumeMounts").get(0).path("mountPath").asText());
    final var approval = StreamSupport.stream(init.path("env").spliterator(), false)
        .filter(item -> "EXPECTED_ARTIFACT_SHA256".equals(item.path("name").asText()))
        .findFirst().orElseThrow();
    assertEquals("matching-session-config",
        approval.at("/valueFrom/configMapKeyRef/name").asText());
    assertEquals("market_reference_sha256", approval.at("/valueFrom/configMapKeyRef/key").asText());
    assertFalse(approval.at("/valueFrom/configMapKeyRef/optional").asBoolean());
    assertTrue(init.path("command").get(2).asText().contains("sha256sum -c -"));
    final var mount = StreamSupport.stream(
            container(pod, application).path("volumeMounts").spliterator(), false)
        .filter(item -> "market-reference".equals(item.path("name").asText()))
        .findFirst().orElseThrow();
    assertEquals("/etc/simplematch/market-reference", mount.path("mountPath").asText());
    assertTrue(mount.path("readOnly").asBoolean());
    return init.path("image").asText();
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
    assertEquals(List.of(
        "ensure_topic matching.commands 5 delete",
        "ensure_topic matching.events 5 delete",
        "ensure_topic account.lifecycle 5 delete",
        "ensure_topic simplematch-connect-configs 1 compact",
        "ensure_topic simplematch-connect-offsets 1 compact",
        "ensure_topic simplematch-connect-status 1 compact"),
        script.lines().map(String::strip)
            .filter(line -> line.startsWith("ensure_topic ")).toList());
    assertFalse(script.contains("marketdata.events"));
    assertFalse(script.contains("simplematch-market-data-connect"));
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
  void localQueryExplicitlySelectsFiveOwnerArtifactTopology() throws Exception {
    final JsonNode local = resource(schemas.render("local"), "Deployment", "query-service")
        .at("/spec/template/spec");
    assertEquals("LOCAL_5_400", environment(container(local, "query-service"),
        "SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE"));
  }

  @Test
  void localMatchingTopologyAndSharedKafkaConfigurationUseFiveOwners() throws Exception {
    final String rendered = schemas.render("local");
    assertEquals(5,
        resource(rendered, "StatefulSet", "matching").path("spec").path("replicas").asInt());
    final String config = resource(rendered, "ConfigMap", "simplematch-platform-config")
        .path("data").path("application.yaml").asText();
    final JsonNode app = new ObjectMapper(new YAMLFactory()).readTree(config).path("simplematch");
    assertEquals(5, app.at("/kafka/partitions/matching-commands").asInt());
    assertEquals(5, app.at("/kafka/partitions/matching-events").asInt());
    assertEquals("LOCAL_5_400", app.at("/matching/topology-profile").asText());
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

  private static void assertLocalMatchingPodQos(JsonNode pod) {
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
    assertFalse(allContainersGuaranteed, "Local Matching Pod must remain Burstable");
  }

  private static JsonNode matchingPod(String manifest) throws Exception {
    return resource(manifest, "StatefulSet", "matching").at("/spec/template/spec");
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
      final var manifests =
          files.filter(path -> path.toString().endsWith(".yaml")).sorted().toList();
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
