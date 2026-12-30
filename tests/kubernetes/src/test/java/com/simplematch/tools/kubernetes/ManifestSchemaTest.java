package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.MappingIterator;
import tools.jackson.dataformat.yaml.YAMLMapper;

/** Verifies Kubernetes manifest schemas, cross-environment topology, and security boundaries. */
@Tag("manifest")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class ManifestSchemaTest {

  enum EnvironmentOverlay {
    LOCAL("local", 5),
    STAGING("staging", 15),
    PRODUCTION("production", 15);

    final String directory;
    final int partitionCount;

    EnvironmentOverlay(String directory, int partitionCount) {
      this.directory = directory;
      this.partitionCount = partitionCount;
    }
  }

  private static final YAMLMapper YAML = YAMLMapper.shared();

  private final Path root = Path.of(System.getProperty("verificationRepoRoot"));
  private Map<EnvironmentOverlay, RenderedManifest> overlays;

  @BeforeAll
  void preparePinnedInputsOnce() throws Exception {
    final ManifestSchemas schemas = ManifestSchemas.prepare(root);
    final var rendered = new EnumMap<EnvironmentOverlay, RenderedManifest>(
        EnvironmentOverlay.class);
    for (EnvironmentOverlay env : EnvironmentOverlay.values()) {
      final String yaml = schemas.renderDirectory(
          root.resolve("deploy/k8s/overlays").resolve(env.directory));
      schemas.validate(yaml);
      rendered.put(env, RenderedManifest.parse(yaml));
    }
    overlays = Map.copyOf(rendered);
  }

  @ParameterizedTest
  @EnumSource(EnvironmentOverlay.class)
  void environmentTopologyAndMatchingObservationContractAgree(EnvironmentOverlay env) {
    final var manifest = overlays.get(env);
    final var expectedProfile = MatchingTopologyProfile.fromPartitionCount(env.partitionCount);

    final JsonNode matchingSts = manifest.requireUnique("StatefulSet", "matching");
    assertEquals(expectedProfile.partitionCount(), matchingSts.at("/spec/replicas").asInt());

    final JsonNode podSpec = matchingSts.at("/spec/template/spec");
    assertFalse(podSpec.path("automountServiceAccountToken").asBoolean(true));

    final JsonNode matching = RenderedManifest.requireContainer(podSpec, "matching");
    assertEquals(expectedProfile.name(),
        RenderedManifest.requireEnv(matching, "MATCHING_TOPOLOGY_PROFILE")
            .path("value").asString());
    assertEquals(env.directory,
        RenderedManifest.requireEnv(matching, "MATCHING_ENVIRONMENT").path("value").asString());
    assertEquals("metadata.labels['apps.kubernetes.io/pod-index']",
        RenderedManifest.requireEnv(matching, "MATCHING_PARTITION_ID")
            .at("/valueFrom/fieldRef/fieldPath").asString());
    assertTrue(matching.has("startupProbe") && matching.has("readinessProbe"));
    final JsonNode statusSidecar = RenderedManifest.requireContainer(podSpec, "runtime-status");
    assertEquals(8081, statusSidecar.at("/ports/0/containerPort").asInt());

    final JsonNode platformApp = YAML.readTree(
        manifest.requireUnique("ConfigMap", "simplematch-platform-config")
            .at("/data/application.yaml").asString()).path("simplematch");
    assertFalse(platformApp.path("kafka").has("partitions"));
    assertEquals(expectedProfile.name(), platformApp.at("/matching/topology-profile").asString());
    assertEquals("matching.commands",
        platformApp.at("/kafka/topics/matching-commands").asString());
    assertEquals("matching.events", platformApp.at("/kafka/topics/matching-events").asString());
    assertEquals(platformApp.at("/kafka/brokers").asString(),
        RenderedManifest.requireEnv(matching, "MATCHING_KAFKA_BROKERS").path("value").asString());
    assertCapacityPolicy(matching);

    if (env == EnvironmentOverlay.LOCAL) {
      final JsonNode queryPod = manifest.requireUnique("Deployment", "trading-query")
          .at("/spec/template/spec");
      assertEquals(expectedProfile.name(),
          RenderedManifest.requireEnv(
              RenderedManifest.requireContainer(queryPod, "trading-query"),
              "SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE").path("value").asString());
    }
  }

  @Test
  void localDatabaseBootstrapAndOwnerFlywayJobsEnforceDedicatedCredentials() {
    final var local = overlays.get(EnvironmentOverlay.LOCAL);
    for (String jobName : List.of(
        "postgres-bootstrap", "postgres-publications", "postgres-publication-readiness")) {
      local.requireUnique("Job", jobName);
    }

    final var flywayJobs = local.byKind("Job").stream()
        .filter(job -> job.at("/metadata/name").asString().endsWith("-flyway"))
        .toList();
    assertFalse(flywayJobs.isEmpty(), "Local overlay must include owner Flyway Jobs");

    for (JsonNode job : flywayJobs) {
      final String name = job.at("/metadata/name").asString();
      final String owner = name.substring(0, name.length() - "-flyway".length());
      final JsonNode containers = job.at("/spec/template/spec/containers");
      assertEquals(1, containers.size(), name + " must have exactly one migrator container");

      final JsonNode container = containers.get(0);
      assertTrue(RenderedManifest.findEnv(container, "SIMPLEMATCH_POSTGRES_DSN").isEmpty(),
          name + " must not retain legacy administrator DSN");

      final Set<String> ownedSecretKeys = StreamSupport.stream(
          container.path("env").spliterator(), false)
          .filter(v -> (owner + "-owner-migration-secrets")
              .equals(v.at("/valueFrom/secretKeyRef/name").asString())
              && v.path("name").asString()
                  .equals(v.at("/valueFrom/secretKeyRef/key").asString()))
          .map(v -> v.path("name").asString())
          .collect(Collectors.toSet());
      assertEquals(Set.of("FLYWAY_URL", "FLYWAY_PASSWORD"), ownedSecretKeys, name);
    }
  }

  @Test
  void riskServiceRequiresMandatoryRuntimeSecret() {
    final JsonNode pod = overlays.get(EnvironmentOverlay.LOCAL)
        .requireUnique("Deployment", "risk-service").at("/spec/template/spec");
    final JsonNode container = RenderedManifest.requireContainer(pod, "risk-service");

    final boolean hasMandatorySecretRef = StreamSupport.stream(
        container.path("env").spliterator(), false)
        .map(env -> env.at("/valueFrom/secretKeyRef"))
        .anyMatch(ref -> "risk-service-secrets".equals(ref.path("name").asString())
            && !ref.path("optional").asBoolean(false));
    final boolean hasMandatoryEnvFrom = StreamSupport.stream(
        container.path("envFrom").spliterator(), false)
        .map(src -> src.path("secretRef"))
        .anyMatch(ref -> "risk-service-secrets".equals(ref.path("name").asString())
            && !ref.path("optional").asBoolean(false));

    assertTrue(hasMandatorySecretRef || hasMandatoryEnvFrom,
        "risk-service must require non-optional risk-service-secrets");
  }

  @Test
  void localMatchingPodRemainsBurstableAndWithoutStaticCpuSelector() {
    final JsonNode pod = overlays.get(EnvironmentOverlay.LOCAL)
        .requireUnique("StatefulSet", "matching").at("/spec/template/spec");
    assertFalse(pod.path("nodeSelector").has("simplematch.io/cpu-manager-static"));
    assertLocalMatchingPodQos(pod);
  }

  private static void assertCapacityPolicy(JsonNode matching) {
    final Map<String, String> requiredSessionKeys = Map.of(
        "MATCHING_INPUT_CAPACITY", "input_capacity",
        "MATCHING_MAX_RESTING_ORDERS_PER_INSTRUMENT", "maximum_resting_orders_per_side",
        "MATCHING_MAX_DISTINCT_COMMANDS", "maximum_distinct_commands");
    requiredSessionKeys.forEach((envName, key) -> {
      final JsonNode entry = RenderedManifest.requireEnv(matching, envName);
      final JsonNode ref = entry.at("/valueFrom/configMapKeyRef");
      assertEquals("matching-session-config", ref.path("name").asString());
      assertEquals(key, ref.path("key").asString());
      assertTrue(ref.path("optional").asBoolean());
      assertFalse(entry.has("value"));
    });
    assertTrue(RenderedManifest.findEnv(matching, "MATCHING_OUTPUT_CAPACITY").isEmpty());
    assertTrue(RenderedManifest.findEnv(matching, "MATCHING_MAX_PENDING_PUBLICATIONS").isEmpty());
  }

  private static void assertLocalMatchingPodQos(JsonNode pod) {
    boolean allGuaranteed = true;
    boolean anyResource = false;
    int containers = 0;
    for (String group : List.of("containers", "initContainers")) {
      for (JsonNode c : pod.path(group)) {
        containers++;
        final JsonNode req = c.path("resources").path("requests");
        final JsonNode lim = c.path("resources").path("limits");
        anyResource |= !req.isEmpty() || !lim.isEmpty();
        allGuaranteed &= req.hasNonNull("cpu") && req.hasNonNull("memory")
            && lim.hasNonNull("cpu") && lim.hasNonNull("memory")
            && req.path("cpu").equals(lim.path("cpu"))
            && req.path("memory").equals(lim.path("memory"));
      }
    }
    assertTrue(containers >= 2);
    assertTrue(anyResource);
    assertFalse(allGuaranteed, "Local Matching Pod must remain Burstable");
  }

  private record RenderedManifest(List<JsonNode> documents) {
    static RenderedManifest parse(String rendered) throws Exception {
      final List<JsonNode> docs = new ArrayList<>();
      try (MappingIterator<JsonNode> it = YAML.readerFor(JsonNode.class).readValues(rendered)) {
        while (it.hasNext()) {
          final JsonNode doc = it.next();
          if (doc != null && !doc.isNull()) {
            docs.add(doc);
          }
        }
      }
      return new RenderedManifest(List.copyOf(docs));
    }

    List<JsonNode> byKind(String kind) {
      return documents.stream()
          .filter(doc -> kind.equals(doc.path("kind").asString()))
          .toList();
    }

    JsonNode requireUnique(String kind, String name) {
      final List<JsonNode> matches = documents.stream()
          .filter(doc -> kind.equals(doc.path("kind").asString())
              && name.equals(doc.at("/metadata/name").asString()))
          .toList();
      if (matches.size() != 1) {
        throw new IllegalStateException(
            "Expected unique " + kind + "/" + name + ", found " + matches.size());
      }
      return matches.getFirst();
    }

    static JsonNode requireContainer(JsonNode podSpec, String name) {
      return StreamSupport.stream(podSpec.path("containers").spliterator(), false)
          .filter(c -> name.equals(c.path("name").asString()))
          .findFirst()
          .orElseThrow(() -> new IllegalStateException("Missing container: " + name));
    }

    static Optional<JsonNode> findEnv(JsonNode container, String name) {
      return StreamSupport.stream(container.path("env").spliterator(), false)
          .filter(env -> name.equals(env.path("name").asString()))
          .findFirst();
    }

    static JsonNode requireEnv(JsonNode container, String name) {
      return findEnv(container, name)
          .orElseThrow(() -> new IllegalStateException("Missing env: " + name));
    }
  }
}
