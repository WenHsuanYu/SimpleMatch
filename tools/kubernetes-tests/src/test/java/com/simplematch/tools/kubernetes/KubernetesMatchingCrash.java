package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** Verifies a real SIGKILL restart before the next public FIX order is submitted. */
final class KubernetesMatchingCrash {
  private final KubernetesBusinessEnvironment.PublicOrder context;
  private final ObjectMapper json = new ObjectMapper();

  KubernetesMatchingCrash(KubernetesBusinessEnvironment.PublicOrder context) {
    this.context = context;
  }

  /** Requires the completed cancel's input offset and one bounded, observed restart. */
  void verify(int partition, long inputOffset) throws Exception {
    if (inputOffset < 0) {
      throw new IllegalArgumentException("Matching crash requires an observed source input offset");
    }
    final var target = context.target();
    final var budget = OperationBudget.start(Duration.ofMinutes(2));
    final String podName = "matching-" + partition;
    final var before = target.client().read("get", "pod", podName, "-o", "json");
    assertEquals(target.run().runId(), before.path("metadata").path("labels")
        .path(OwnedNamespace.OWNER_LABEL).asText());
    final var oldClaim = claim(before);
    final String oldOwner = target.matchingRuntime(before)
        .path("admission").path("owner_id").asText();
    final String ownerPrefix = podName + ":" + before.path("metadata").path("uid").asText();
    assertTrue(oldOwner.matches(Pattern.quote(ownerPrefix) + ":[0-9a-f]{32}"),
        "A crash must start from a unique, attested process holder");
    final String leaseName = "matching-partition-" + String.format(Locale.ROOT, "%02d", partition);
    assertEquals(oldOwner, target.client().read("get", "lease", leaseName, "-o", "json")
        .path("spec").path("holderIdentity").asText());
    final String oldContainerId = matchingContainer(before).path("containerID").asText();
    assertTrue(oldContainerId.matches("containerd://[0-9a-f]{64}"));
    KubernetesMatchingPause.crash(context, partition,
        before.path("metadata").path("uid").asText(), oldContainerId);

    JsonNode after;
    do {
      budget.remaining();
      after = target.client().find("get", "pod", podName, "--ignore-not-found", "-o", "json")
          .orElseGet(json::createObjectNode);
      if (crashRestarted(before, after, oldOwner)) {
        break;
      }
      Thread.sleep(budget.remaining(Duration.ofMillis(500)));
    } while (true);

    final var newClaim = claim(after);
    assertEquals(oldClaim.path("metadata").path("uid"), newClaim.path("metadata").path("uid"));
    assertEquals(oldClaim.path("spec").path("volumeName"),
        newClaim.path("spec").path("volumeName"));
    save("matching-crash-owner.json", Map.of(
        "podUid", after.path("metadata").path("uid").asText(),
        "node", after.path("spec").path("nodeName").asText(),
        "oldContainerId", oldContainerId,
        "newContainerId", matchingContainer(after).path("containerID").asText(),
        "oldHolder", oldOwner,
        "terminatedMessage", matchingContainer(after).path("lastState")
            .path("terminated").path("message").asText(),
        "restartCount", matchingContainer(after).path("restartCount").asInt(),
        "lastExitCode", matchingContainer(after).path("lastState").path("terminated")
            .path("exitCode").asInt()));

    final String ownerUid = after.path("metadata").path("uid").asText();
    while (true) {
      budget.remaining();
      final var observed = target.client().readWithin(budget.remaining(Duration.ofSeconds(15)),
          "get", "pod", podName, "-o", "json");
      if (!crashRestarted(before, observed, oldOwner)
          || !sameObservedSuccessor(after, observed)) {
        throw new IllegalStateException(
            "The observed SIGKILL successor changed identity during recovery");
      }
      // `kubectl exec` into a newly running container can fail before its
      // readiness probe and metrics file become available. Wait on the
      // independently observed Pod readiness rather than swallowing an exec
      // or API failure and accidentally accepting another incarnation.
      if (!readyForRuntimeProbe(before, observed, oldOwner)) {
        Thread.sleep(budget.remaining(Duration.ofMillis(500)));
        continue;
      }
      final var runtime = target.matchingRuntime(observed);
      budget.remaining();
      if (recoveredSuccessor(runtime, podName, ownerUid, oldOwner, partition, inputOffset)) {
        final String newOwner = runtime.path("admission").path("owner_id").asText();
        final var confirmed = target.client().readWithin(budget.remaining(Duration.ofSeconds(15)),
            "get", "pod", podName, "-o", "json");
        if (!readyForRuntimeProbe(before, confirmed, oldOwner)
            || !sameObservedSuccessor(after, confirmed)) {
          throw new IllegalStateException(
              "Matching successor identity or readiness changed during runtime observation");
        }
        assertEquals(newOwner, target.client().readWithin(budget.remaining(Duration.ofSeconds(15)),
            "get", "lease", leaseName, "-o", "json")
            .path("spec").path("holderIdentity").asText());
        assertEquals(partition, runtime.path("admission").path("partition_id").asInt());
        budget.remaining();
        save("matching-crash-runtime.json", runtime);
        return;
      }
      Thread.sleep(budget.remaining(Duration.ofMillis(500)));
    }
  }

  /** Requires a verified same-Pod SIGKILL successor and its own Ready condition. */
  static boolean readyForRuntimeProbe(JsonNode before, JsonNode current, String previousHolder) {
    return crashRestarted(before, current, previousHolder)
        && KubernetesJobs.condition(current, "Ready");
  }

  /** Pins the first observed successor instead of accepting a different later container. */
  static boolean sameObservedSuccessor(JsonNode initial, JsonNode current) {
    final var original = matchingContainer(initial);
    final var observed = matchingContainer(current);
    final String id = original.path("containerID").asText();
    final String started = original.path("state").path("running").path("startedAt").asText();
    return id.matches("containerd://[0-9a-f]{64}") && !started.isBlank()
        && initial.path("metadata").path("uid").equals(current.path("metadata").path("uid"))
        && initial.path("metadata").path("name").equals(current.path("metadata").path("name"))
        && initial.path("spec").path("nodeName").equals(current.path("spec").path("nodeName"))
        && original.path("containerID").equals(observed.path("containerID"))
        && original.path("restartCount").equals(observed.path("restartCount"))
        && original.path("state").path("running").path("startedAt")
            .equals(observed.path("state").path("running").path("startedAt"));
  }

  /** Prevents stale metrics retained in the same Pod's emptyDir from certifying recovery. */
  static boolean recoveredSuccessor(JsonNode runtime, String podName, String podUid,
      String oldHolder, int partition, long completedOffset) {
    final String newHolder = runtime.path("admission").path("owner_id").asText();
    return newHolder.matches(Pattern.quote(podName + ":" + podUid) + ":[0-9a-f]{32}")
        && !newHolder.equals(oldHolder)
        && "READY".equals(runtime.path("runtime_state").asText())
        && "OPEN".equals(runtime.path("partition_state").asText())
        && runtime.path("admission").path("ownership_permitted").asBoolean()
        && runtime.path("admission").path("recovery_complete").asBoolean()
        && runtime.path("highest_contiguous_completed_offset").asLong(-1)
            >= completedOffset
        && runtime.path("admission").path("partition_id").asInt(-1) == partition;
  }

  /** Observes the SIGKILL restart before waiting for recovery and Pod readiness. */
  static boolean crashRestarted(JsonNode before, JsonNode after, String previousHolder) {
    final var previous = matchingContainer(before);
    final var current = matchingContainer(after);
    final String previousContainer = previous.path("containerID").asText();
    final String currentContainer = current.path("containerID").asText();
    final String uid = before.path("metadata").path("uid").asText();
    final String podName = before.path("metadata").path("name").asText();
    final String node = before.path("spec").path("nodeName").asText();
    final var terminated = current.path("lastState").path("terminated");
    return !uid.isBlank() && !podName.isBlank()
        && previousHolder.matches(Pattern.quote(podName + ":" + uid) + ":[0-9a-f]{32}")
        && previousHolder.equals(terminated.path("message").asText())
        && "Error".equals(terminated.path("reason").asText())
        && uid.equals(after.path("metadata").path("uid").asText())
        && !node.isBlank() && node.equals(after.path("spec").path("nodeName").asText())
        && previousContainer.matches("containerd://[0-9a-f]{64}")
        && currentContainer.matches("containerd://[0-9a-f]{64}")
        && !previousContainer.equals(currentContainer)
        && previousContainer.equals(terminated.path("containerID").asText())
        && validRestartTiming(previous, terminated, current)
        && previous.path("restartCount").isIntegralNumber()
        && current.path("restartCount").asInt(-1) == previous.path("restartCount").asInt() + 1
        && terminated.path("exitCode").asInt(-1) == 137;
  }

  private static boolean validRestartTiming(
      JsonNode previous, JsonNode terminated, JsonNode current) {
    try {
      final Instant oldStarted = Instant.parse(
          previous.path("state").path("running").path("startedAt").asText());
      final Instant terminatedStarted = Instant.parse(terminated.path("startedAt").asText());
      final Instant terminatedFinished = Instant.parse(terminated.path("finishedAt").asText());
      final Instant currentStarted = Instant.parse(
          current.path("state").path("running").path("startedAt").asText());
      return oldStarted.equals(terminatedStarted)
          && !terminatedFinished.isBefore(terminatedStarted)
          && !currentStarted.isBefore(terminatedFinished);
    } catch (DateTimeParseException invalid) {
      return false;
    }
  }

  private static JsonNode matchingContainer(JsonNode pod) {
    final var matching = java.util.stream.StreamSupport.stream(
        pod.path("status").path("containerStatuses").spliterator(), false)
        .filter(value -> "matching".equals(value.path("name").asText())).toList();
    return matching.size() == 1 ? matching.getFirst() : MissingNode.getInstance();
  }

  private JsonNode claim(JsonNode pod) throws Exception {
    final String claimName = java.util.stream.StreamSupport.stream(
        pod.path("spec").path("volumes").spliterator(), false)
        .filter(value -> "matching-baseline".equals(value.path("name").asText()))
        .map(value -> value.path("persistentVolumeClaim").path("claimName").asText())
        .findFirst().orElseThrow();
    return context.target().client().read("get", "pvc", claimName, "-o", "json");
  }

  private void save(String name, Object value) throws Exception {
    Files.write(context.target().run().evidence().resolve(name), json.writeValueAsBytes(value));
  }
}
