package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KubernetesDiagnosticsTest {
  @TempDir Path temporary;

  @Test
  void retainsFailedControlPlaneExitAndLogsFromItsActualNamespace() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final var pod = Map.of("apiVersion", "v1", "kind", "Pod", "metadata",
          Map.of("name", "kube-scheduler", "namespace", "kube-system"),
          "spec", Map.of("containers", List.of(Map.of("name", "scheduler"))), "status",
          Map.of("containerStatuses", List.of(Map.of("name", "scheduler", "restartCount", 2,
              "state", Map.of("running", Map.of()), "lastState",
              Map.of("terminated", Map.of("reason", "Error", "exitCode", 1))))));
      api.put("/api/v1/namespaces/kube-system/pods", Map.of("apiVersion", "v1", "kind", "PodList",
          "items", List.of(pod)));
      api.put("/api/v1/namespaces/kube-system/pods/kube-scheduler", pod);
      api.put("/api/v1/namespaces/kube-system/pods/kube-scheduler/log",
          "leader election lost password=fixture-secret");
      new KubernetesDiagnostics(api.client(), new VerificationContext("run", temporary),
          Duration.ofSeconds(10)).controlPlane();
      final var snapshot = api.json.readTree(
          temporary.resolve("diagnostics-control-plane.json").toFile());
      assertTrue(snapshot.at("/items/0/status/containerStatuses/0/lastState/terminated")
          .path("reason").asText().equals("Error"));
      final String logs =
          Files.readString(temporary.resolve("diagnostics-control-kube-scheduler.log"));
      assertTrue(logs.contains("leader election lost"));
      assertFalse(logs.contains("fixture-secret"));
      assertTrue(api.requests.stream().anyMatch(uri ->
          uri.startsWith("/api/v1/namespaces/kube-system/pods/kube-scheduler/log")
              && uri.contains("previous=true")));
    }
  }

  @Test
  void capturesUnreadyMatchingRuntimeFromItsRunOwnedPodProxy() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final var pod = api.json.readTree(
          """
              {"metadata":{"name":"matching-4","namespace":"scenario","uid":"pod-uid",
               "labels":{"simplematch.io/verification-run":"run"}},
               "status":{"conditions":[{"type":"Ready","status":"False"}]}}
          """);
      api.put("/api/v1/namespaces/scenario/pods/matching-4:8081/proxy/runtime-metrics.json",
          Map.of("runtime_state", "RUNNING", "partition_state", "RECOVERING"));

      new KubernetesDiagnostics(api.client(), new VerificationContext("run", temporary),
          Duration.ofSeconds(10)).matchingRuntime(pod);

      final var snapshot = api.json.readTree(
          temporary.resolve("diagnostics-matching-4-runtime.json").toFile());
      assertTrue(snapshot.path("runtime").path("runtime_state").asText().equals("RUNNING"));
      assertTrue(snapshot.path("podUid").asText().equals("pod-uid"));
      assertTrue(api.requests.stream().anyMatch(uri -> uri.contains("matching-4")
          && uri.contains("runtime-metrics.json")));
    }
  }

  @Test
  void refusesMatchingRuntimeProbeForForeignRun() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final var foreign = api.json.readTree(
          """
              {"metadata":{"name":"matching-4","namespace":"scenario","uid":"pod-uid",
               "labels":{"simplematch.io/verification-run":"another-run"}}}
          """);
      assertThrows(IllegalArgumentException.class, () ->
          new KubernetesDiagnostics(api.client(), new VerificationContext("run", temporary),
              Duration.ofSeconds(10)).matchingRuntime(foreign));
      assertFalse(Files.exists(temporary.resolve("diagnostics-matching-4-runtime.json")));
      assertTrue(api.requests.isEmpty());
    }
  }

  @Test
  void cannotOverwriteForeignFileThroughDiagnosticSnapshotSymlink() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final Path foreign = temporary.resolve("foreign-snapshot.txt");
      Files.writeString(foreign, "foreign snapshot");
      Files.createSymbolicLink(temporary.resolve("diagnostics-matching-4-runtime.json"), foreign);
      final var pod = api.json.readTree(
          """
          {"metadata":{"name":"matching-4","namespace":"scenario","uid":"owned-pod",
           "labels":{"simplematch.io/verification-run":"run"}}}
          """);
      api.put("/api/v1/namespaces/scenario/pods/matching-4:8081/proxy/runtime-metrics.json",
          Map.of("runtime_state", "RECOVERING"));
      assertThrows(java.io.IOException.class, () ->
          new KubernetesDiagnostics(api.client(), new VerificationContext("run", temporary),
              Duration.ofSeconds(10)).matchingRuntime(pod));
      assertEquals("foreign snapshot", Files.readString(foreign));
    }
  }

  @Test
  void cannotAppendContainerLogsThroughDiagnosticSymlink() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      final Path foreign = temporary.resolve("foreign-log.txt");
      Files.writeString(foreign, "foreign log");
      Files.createSymbolicLink(temporary.resolve("diagnostics-control-kube-scheduler.log"),
          foreign);
      final var pod = Map.of("apiVersion", "v1", "kind", "Pod", "metadata",
          Map.of("name", "kube-scheduler", "namespace", "kube-system"),
          "spec", Map.of("containers", List.of(Map.of("name", "scheduler"))), "status",
          Map.of("containerStatuses", List.of(Map.of("name", "scheduler", "restartCount", 1,
              "state", Map.of("running", Map.of())))));
      api.put("/api/v1/namespaces/kube-system/pods", Map.of("apiVersion", "v1", "kind",
          "PodList", "items", List.of(pod)));
      api.put("/api/v1/namespaces/kube-system/pods/kube-scheduler", pod);
      api.put("/api/v1/namespaces/kube-system/pods/kube-scheduler/log", "owned diagnostic");
      new KubernetesDiagnostics(api.client(), new VerificationContext("run", temporary),
          Duration.ofSeconds(10)).controlPlane();
      assertEquals("foreign log", Files.readString(foreign));
    }
  }
}
