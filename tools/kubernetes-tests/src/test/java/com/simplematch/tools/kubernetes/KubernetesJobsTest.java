package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class KubernetesJobsTest {
  @TempDir Path temporary;

  @Test
  void nativeCompletionDoesNotDependOnPodDiagnostics() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      configure(api, "Complete");
      api.put("/api/v1/namespaces/scenario/pods", Map.of("apiVersion", "v1",
          "kind", "PodList", "items", List.of()));
      KubernetesJobs.awaitComplete(
          api.client(), "migration", new VerificationContext("run", temporary));
    }
  }

  @Test
  void terminalFailureRetainsRedactedCauseBeforeThrowing() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      configure(api, "Failed");
      assertThrows(IllegalStateException.class, () -> KubernetesJobs.awaitComplete(api.client(),
          "migration", new VerificationContext("run", temporary)));
      final String logs = Files.readString(temporary.resolve("migration-failed.log"));
      assertTrue(logs.contains("retry cause"));
      Assertions.assertFalse(logs.contains("fixture-secret"));
    }
  }

  @Test
  void riskObservationUsesCompletedJobWithoutFileHandoff() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      configure(api, "Complete");
      final var succeeded = new ObjectMapper().valueToTree(pod("succeeded", "Succeeded", 0));
      ((ObjectNode) succeeded.at("/spec/containers/0")).put("name", "verifier");
      ((ObjectNode) succeeded.at("/status/containerStatuses/0")).put("name", "verifier");
      api.put("/api/v1/namespaces/scenario/pods", Map.of("apiVersion", "v1", "kind", "PodList",
          "items", List.of(succeeded)));
      api.put("/api/v1/namespaces/scenario/pods/succeeded", succeeded);
      final String observation =
          "{\"rm1Observation\":{\"selected\":{},\"request\":{\"commandId\":\"command\"},"
              + "\"record\":{}}}";
      api.log("succeeded", "Kafka diagnostic\n" + observation + "\n");
      final var client = api.client();
      final var run = new VerificationContext("run", temporary);
      assertEquals("command", RiskCommandProbe.completedObservation(client, "migration", run)
          .at("/request/commandId").asText());
      assertTrue(api.requests.stream().anyMatch(uri -> uri.contains("/pods/succeeded/log")));
      api.log("succeeded", observation + "\n" + observation + "\n");
      assertThrows(IllegalStateException.class,
          () -> RiskCommandProbe.completedObservation(client, "migration", run));
      api.log("succeeded", "Kafka diagnostic only\n");
      assertThrows(IllegalStateException.class,
          () -> RiskCommandProbe.completedObservation(client, "migration", run));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void preservesInitOnlyAndPreviousExecutionLogsOnFailure(boolean initOnly)
      throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      configure(api, "Failed");
      final var failed = new LinkedHashMap<>(pod("failed", "Failed", 1));
      if (initOnly) {
        failed.put(
            "spec",
            Map.of(
                "containers",
                List.of(Map.of("name", "main", "image", "fixture:tag")),
                "initContainers",
                List.of(Map.of("name", "wait-for-postgres", "image", "fixture:tag"))));
        failed.put("status", Map.of("phase", "Failed", "initContainerStatuses",
            List.of(Map.of("name", "wait-for-postgres", "state",
                Map.of("terminated", Map.of("exitCode", 1))))));
      } else {
        failed.put(
            "status",
            Map.of(
                "phase",
                "Failed",
                "containerStatuses",
                List.of(
                    Map.of(
                        "name",
                        "main",
                        "state",
                        Map.of("waiting", Map.of("reason", "CrashLoopBackOff")),
                        "lastState",
                        Map.of("terminated", Map.of("exitCode", 1))))));
      }
      api.put("/api/v1/namespaces/scenario/pods/failed", failed);
      api.put("/api/v1/namespaces/scenario/pods", Map.of("apiVersion", "v1", "kind", "PodList",
          "items", List.of(failed, pod("succeeded", "Succeeded", 0))));
      assertThrows(IllegalStateException.class, () -> KubernetesJobs.awaitComplete(
          api.client(), "migration", new VerificationContext("run", temporary)));
      assertTrue(
          Files.readString(temporary.resolve("migration-failed.log")).contains("retry cause"));
      assertTrue(api.requests.stream().anyMatch(uri -> uri.contains("/pods/failed/log")
          && uri.contains(initOnly ? "container=wait-for-postgres" : "previous=true")));
    }
  }

  private void configure(KubernetesApiFixture api, String condition) throws Exception {
    api.put("/apis/batch/v1/namespaces/scenario/jobs/migration", Map.of("apiVersion", "batch/v1",
        "kind", "Job", "metadata", Map.of("name", "migration", "uid", "job-uid", "labels",
            Map.of(OwnedNamespace.OWNER_LABEL, "run")), "status", Map.of("conditions",
            List.of(Map.of("type", condition, "status", "True")))));
    final var failed = pod("failed", "Failed", 1);
    final var succeeded = pod("succeeded", "Succeeded", 0);
    api.put("/api/v1/namespaces/scenario/pods", Map.of("apiVersion", "v1", "kind", "PodList",
        "items", List.of(failed, succeeded)));
    api.put("/api/v1/namespaces/scenario/pods/failed", failed);
    api.put("/api/v1/namespaces/scenario/pods/succeeded", succeeded);
    api.log("failed", "retry cause password=fixture-secret\n");
  }

  private Map<String, Object> pod(String name, String phase, int exit) {
    return Map.of(
        "apiVersion",
        "v1",
        "kind",
        "Pod",
        "metadata",
        Map.of(
            "name",
            name,
            "namespace",
            "scenario",
            "uid",
            name + "-uid",
            "labels",
            Map.of(OwnedNamespace.OWNER_LABEL, "run"),
            "ownerReferences",
            List.of(Map.of("kind", "Job", "uid", "job-uid"))),
        "spec",
        Map.of(
            "containers",
            List.of(
                Map.of(
                    "name",
                    "main",
                    "image",
                    "fixture:tag"))),
        "status",
        Map.of(
            "phase",
            phase,
            "containerStatuses",
            List.of(
                Map.of("name", "main", "state", Map.of("terminated", Map.of("exitCode", exit))))));
  }
}
