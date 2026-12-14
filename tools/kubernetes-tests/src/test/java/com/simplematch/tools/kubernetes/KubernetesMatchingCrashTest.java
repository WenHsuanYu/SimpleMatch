package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

/** Checks that normal Pod replacement cannot pass as an abrupt process crash. */
final class KubernetesMatchingCrashTest {
  private final ObjectMapper json = new ObjectMapper();
  private static final String PREVIOUS_HOLDER = "matching-4:original:" + "a".repeat(32);

  @Test
  void requiresSamePodNewContainerAndSigkillExit() throws Exception {
    final var before =
        json.readTree(
            """
            {"metadata":{"uid":"original","name":"matching-4"},"spec":{"nodeName":"worker-1"},
             "status":{"containerStatuses":[{"name":"matching","restartCount":0,
               "containerID":"containerd://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
               "state":{"running":{"startedAt":"2026-12-07T01:00:00Z"}}}]}}
            """);
    final var after =
        json.readTree(
            """
            {"metadata":{"uid":"original","name":"matching-4"},"spec":{"nodeName":"worker-1"},
             "status":{"conditions":[{"type":"Ready","status":"True"}],
               "containerStatuses":[{"name":"matching","restartCount":1,
                 "containerID":"containerd://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                 "state":{"running":{"startedAt":"2026-12-07T01:02:00Z"}},
                 "lastState":{"terminated":{"exitCode":137,"reason":"Error",
                   "message":"matching-4:original:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                   "containerID":"containerd://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                   "startedAt":"2026-12-07T01:00:00Z",
                   "finishedAt":"2026-12-07T01:01:00Z"}}}]}}
            """);

    assertTrue(KubernetesMatchingCrash.crashRestarted(before, after, PREVIOUS_HOLDER));
    assertTrue(KubernetesMatchingCrash.sameObservedSuccessor(after, after));
    final var anotherSuccessor = after.deepCopy();
    ((ObjectNode) anotherSuccessor.path("status").path("containerStatuses").get(0))
        .put("containerID", "containerd://" + "c".repeat(64));
    assertTrue(KubernetesMatchingCrash.crashRestarted(before, anotherSuccessor,
        PREVIOUS_HOLDER), "The first predecessor alone cannot distinguish successors B and C");
    assertFalse(KubernetesMatchingCrash.sameObservedSuccessor(after, anotherSuccessor),
        "A subsequent container must not inherit the original restart's evidence receipt");
    final var differentStart = after.deepCopy();
    ((ObjectNode) differentStart.path("status").path("containerStatuses").get(0)
        .path("state").path("running")).put("startedAt", "2026-12-07T01:03:00Z");
    assertFalse(KubernetesMatchingCrash.sameObservedSuccessor(after, differentStart));

    final var foreignTermination = after.deepCopy();
    ((ObjectNode) foreignTermination.path("status").path("containerStatuses").get(0)
        .path("lastState").path("terminated"))
        .put("containerID", "containerd://" + "c".repeat(64));
    assertFalse(KubernetesMatchingCrash.crashRestarted(
        before, foreignTermination, PREVIOUS_HOLDER));

    final var unprovenTermination = after.deepCopy();
    ((ObjectNode) unprovenTermination.path("status").path("containerStatuses").get(0)
        .path("lastState").path("terminated")).remove("finishedAt");
    assertFalse(KubernetesMatchingCrash.crashRestarted(
        before, unprovenTermination, PREVIOUS_HOLDER));

    final var notRunning = after.deepCopy();
    ((ObjectNode) notRunning.path("status").path("containerStatuses").get(0)
        .path("state")).remove("running");
    assertFalse(KubernetesMatchingCrash.crashRestarted(before, notRunning, PREVIOUS_HOLDER));

    final var reversedRestart = after.deepCopy();
    ((ObjectNode) reversedRestart.path("status").path("containerStatuses").get(0)
        .path("state").path("running")).put("startedAt", "2026-12-07T00:59:00Z");
    assertFalse(KubernetesMatchingCrash.crashRestarted(before, reversedRestart, PREVIOUS_HOLDER));

    final var unknownTermination = after.deepCopy();
    ((ObjectNode) unknownTermination.path("status").path("containerStatuses").get(0)
        .path("lastState").path("terminated")).put("reason", "ContainerStatusUnknown");
    assertFalse(KubernetesMatchingCrash.crashRestarted(
        before, unknownTermination, PREVIOUS_HOLDER));

    final var differentPod = after.deepCopy();
    ((ObjectNode) differentPod.path("metadata")).put("uid", "replacement");
    assertFalse(KubernetesMatchingCrash.crashRestarted(before, differentPod, PREVIOUS_HOLDER));

    final var normalExit = after.deepCopy();
    ((ObjectNode) normalExit.path("status").path("containerStatuses").get(0)
        .path("lastState").path("terminated")).put("exitCode", 0);
    assertFalse(KubernetesMatchingCrash.crashRestarted(before, normalExit, PREVIOUS_HOLDER));

    final var sameContainer = after.deepCopy();
    ((ObjectNode) sameContainer.path("status").path("containerStatuses").get(0))
        .put("containerID", before.path("status").path("containerStatuses").get(0)
            .path("containerID").asText());
    assertFalse(KubernetesMatchingCrash.crashRestarted(before, sameContainer, PREVIOUS_HOLDER));

    final var unrelatedRestart = after.deepCopy();
    ((ObjectNode) unrelatedRestart.path("status").path("containerStatuses").get(0))
        .put("restartCount", 2);
    assertFalse(KubernetesMatchingCrash.crashRestarted(before, unrelatedRestart, PREVIOUS_HOLDER));

    final var notReady = after.deepCopy();
    ((ObjectNode) notReady.path("status").path("conditions").get(0)).put("status", "False");
    assertTrue(KubernetesMatchingCrash.crashRestarted(before, notReady, PREVIOUS_HOLDER),
        "The SIGKILL restart must be observable before recovery reaches READY");
    assertFalse(KubernetesMatchingCrash.readyForRuntimeProbe(before, notReady, PREVIOUS_HOLDER),
        "The new container must pass its own readiness before kubectl exec can probe metrics");
    assertTrue(KubernetesMatchingCrash.readyForRuntimeProbe(before, after, PREVIOUS_HOLDER));

    final var wrongMessage = after.deepCopy();
    ((ObjectNode) wrongMessage.path("status").path("containerStatuses").get(0)
        .path("lastState").path("terminated")).put("message", "foreign-owner");
    assertFalse(KubernetesMatchingCrash.crashRestarted(before, wrongMessage, PREVIOUS_HOLDER));
    assertFalse(KubernetesMatchingCrash.readyForRuntimeProbe(before, wrongMessage,
        PREVIOUS_HOLDER), "A ready foreign or uncorrelated container must never be probed");
  }

  @Test
  void recoveredMetricsMustBelongToTheNewIncarnationNotTheOldEmptyDirFile() throws Exception {
    final var metrics = json.readTree(
        """
        {"runtime_state":"READY","partition_state":"OPEN",
         "highest_contiguous_completed_offset":12,
         "admission":{"partition_id":4,"owner_id":"matching-4:original:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                      "ownership_permitted":true,"recovery_complete":true}}
        """);
    assertTrue(KubernetesMatchingCrash.recoveredSuccessor(metrics, "matching-4", "original",
        PREVIOUS_HOLDER, 4, 12));
    final var stale = metrics.deepCopy();
    ((ObjectNode) stale.path("admission")).put("owner_id", PREVIOUS_HOLDER);
    assertFalse(KubernetesMatchingCrash.recoveredSuccessor(stale, "matching-4", "original",
        PREVIOUS_HOLDER, 4, 12), "The old container's persisted metrics are not recovery proof");
    final var foreign = metrics.deepCopy();
    ((ObjectNode) foreign.path("admission")).put("owner_id",
        "matching-4:foreign:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    assertFalse(KubernetesMatchingCrash.recoveredSuccessor(foreign, "matching-4", "original",
        PREVIOUS_HOLDER, 4, 12));
    final var behind = metrics.deepCopy();
    ((ObjectNode) behind).put("highest_contiguous_completed_offset", 11);
    assertFalse(KubernetesMatchingCrash.recoveredSuccessor(behind, "matching-4", "original",
        PREVIOUS_HOLDER, 4, 12));
  }
}
