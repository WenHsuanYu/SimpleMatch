package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Guards explicit topology selection for the existing in-cluster Kafka observer. */
class KubernetesMatchingEventsTest {
  private final Path root = Path.of(System.getProperty("verificationRepoRoot"));

  @Test
  void observerPodSelectsLocalOrStandardWithoutChangingThePinnedManifest() throws Exception {
    final var local = KubernetesMatchingEvents.observerPod(root,
        MatchingTopologyProfile.LOCAL_5_400);
    final var standard = KubernetesMatchingEvents.observerPod(root,
        MatchingTopologyProfile.STANDARD_15_150);
    final var localCommand = local.at("/spec/containers/0/command");
    final var standardCommand = standard.at("/spec/containers/0/command");
    assertEquals("--topology-profile", localCommand.get(localCommand.size() - 2).asText());
    assertEquals("LOCAL_5_400", localCommand.get(localCommand.size() - 1).asText());
    assertEquals("--topology-profile", standardCommand.get(standardCommand.size() - 2).asText());
    assertEquals("STANDARD_15_150", standardCommand.get(standardCommand.size() - 1).asText());
  }

  @Test
  void criticalAndSourceObserversStartDistinctBoundedPods() throws Exception {
    final var initial = KubernetesMatchingEvents.observerPod(root,
        MatchingTopologyProfile.LOCAL_5_400);
    final var critical = KubernetesMatchingEvents.observerPod(root,
        MatchingTopologyProfile.LOCAL_5_400, "critical-consumer-kafka-observer-critical");
    final var source = KubernetesMatchingEvents.observerPod(root,
        MatchingTopologyProfile.LOCAL_5_400, "critical-consumer-kafka-observer-source");
    assertEquals("critical-consumer-kafka-observer",
        initial.at("/metadata/name").asText());
    assertEquals("critical-consumer-kafka-observer-critical",
        critical.at("/metadata/name").asText());
    assertEquals("critical-consumer-kafka-observer-source",
        source.at("/metadata/name").asText());
    assertEquals(600, initial.at("/spec/activeDeadlineSeconds").asInt());
    assertEquals(600, critical.at("/spec/activeDeadlineSeconds").asInt());
    assertEquals(600, source.at("/spec/activeDeadlineSeconds").asInt());
  }

  @Test
  void observerDeleteRequiresTheOriginalPodUidAndRunOwner() {
    final var identity = new KubernetesObserverPodLifecycle.PodIdentity(
        "critical-consumer-kafka-observer", "run-ns", "run-1", "first-uid");
    final var current = observedPod("first-uid", "run-1", "Running", "True");
    final var options = KubernetesObserverPodLifecycle.deletionOptions(current, identity);
    assertEquals("first-uid", options.at("/preconditions/uid").asText());
    assertEquals("42", options.at("/preconditions/resourceVersion").asText());
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.deletionOptions(
            observedPod("replacement", "run-1", "Running", "True"), identity));
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.deletionOptions(
            observedPod("first-uid", "different-run", "Running", "True"), identity));
    final var wrongNamespace = observedPod("first-uid", "run-1", "Running", "True")
        .deepCopy();
    ((com.fasterxml.jackson.databind.node.ObjectNode) wrongNamespace.path("metadata"))
        .put("namespace", "other-ns");
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.deletionOptions(wrongNamespace, identity));
    final var missingVersion = observedPod("first-uid", "run-1", "Running", "True")
        .deepCopy();
    ((com.fasterxml.jackson.databind.node.ObjectNode) missingVersion.path("metadata"))
        .remove("resourceVersion");
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.deletionOptions(missingVersion, identity));
  }

  @Test
  void observerCreationBindsCleanupToTheCreatedUidAndOwner() {
    final var created = observedPod("created-uid", "run-1", "Pending", "False");
    final var identity = KubernetesObserverPodLifecycle.createdIdentity(
        created, "critical-consumer-kafka-observer", "run-ns", "run-1");
    assertEquals("created-uid", identity.uid());
    assertEquals("run-1", identity.runId());
    assertEquals("created-uid", KubernetesObserverPodLifecycle.deletionOptions(
        created, identity).at("/preconditions/uid").asText());
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.createdIdentity(
            observedPod("replacement-uid", "different-run", "Pending", "False"),
            "critical-consumer-kafka-observer", "run-ns", "run-1"));
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.createdIdentity(
            created, "critical-consumer-kafka-observer-source", "run-ns", "run-1"));
    final var missingUid = observedPod("created-uid", "run-1", "Pending", "False")
        .deepCopy();
    ((com.fasterxml.jackson.databind.node.ObjectNode) missingUid.path("metadata"))
        .remove("uid");
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesObserverPodLifecycle.createdIdentity(
            missingUid, "critical-consumer-kafka-observer", "run-ns", "run-1"));
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.deletionOptions(
            observedPod("replacement-uid", "run-1", "Running", "True"), identity));
  }

  @Test
  void observerRetriesOnlyTransientGetAndDeleteVersionConflicts() {
    assertFalse(KubernetesObserverPodLifecycle.transientGetFailure(new IOException()));
    assertFalse(KubernetesObserverPodLifecycle.resourceVersionConflict(new IOException()));
    assertTrue(KubernetesObserverPodLifecycle.transientGetFailure(
        new IOException("Error from server (ServiceUnavailable): API temporarily unavailable")));
    assertTrue(KubernetesObserverPodLifecycle.transientGetFailure(
        new IOException("connection refused")));
    assertFalse(KubernetesObserverPodLifecycle.transientGetFailure(
        new IOException("Error from server (Forbidden): cannot get pods")));
    assertFalse(KubernetesObserverPodLifecycle.transientGetFailure(
        new IOException("Error from server (NotFound): pods not found")));
    assertFalse(KubernetesObserverPodLifecycle.transientGetFailure(
        new IOException("Pod UID 500 is no longer owned by this run")));
    assertTrue(KubernetesObserverPodLifecycle.resourceVersionConflict(
        new IOException("Error from server (Conflict): the object has been modified")));
    assertFalse(KubernetesObserverPodLifecycle.resourceVersionConflict(
        new IOException("Error from server (Forbidden): cannot delete pods")));
    assertFalse(KubernetesObserverPodLifecycle.resourceVersionConflict(
        new IOException("Error from server (NotFound): pods not found")));
  }

  @Test
  void observerMustBeReadyAndHaveTimeToFinishItsKafkaOperation() {
    final var identity = new KubernetesObserverPodLifecycle.PodIdentity(
        "critical-consumer-kafka-observer", "run-ns", "run-1", "first-uid");
    final var ready = observedPod("first-uid", "run-1", "Running", "True");
    final Instant startedAt = Instant.parse("2026-11-29T00:00:00Z");
    KubernetesObserverPodLifecycle.requireReadyPod(
        ready, identity, startedAt.plusSeconds(500), Duration.ofSeconds(75));
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.requireReadyPod(
        ready, identity, startedAt.plusSeconds(550), Duration.ofSeconds(75)));
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.requireReadyPod(
        observedPod("first-uid", "run-1", "Failed", "False"), identity,
        startedAt.plusSeconds(10), Duration.ofSeconds(75)));
    assertThrows(IllegalStateException.class,
        () -> KubernetesObserverPodLifecycle.requireReadyPod(
        observedPod("second-uid", "run-1", "Running", "True"), identity,
        startedAt.plusSeconds(10), Duration.ofSeconds(75)));
  }

  private static JsonNode observedPod(String uid, String runId, String phase, String ready) {
    return new ObjectMapper().valueToTree(Map.of(
        "kind", "Pod",
        "metadata", Map.of("name", "critical-consumer-kafka-observer",
            "namespace", "run-ns", "uid", uid, "resourceVersion", "42",
            "labels", Map.of(OwnedNamespace.OWNER_LABEL, runId)),
        "spec", Map.of("activeDeadlineSeconds", 600),
        "status", Map.of("phase", phase, "startTime", "2026-11-29T00:00:00Z",
            "conditions", List.of(Map.of("type", "Ready", "status", ready)))));
  }
}
