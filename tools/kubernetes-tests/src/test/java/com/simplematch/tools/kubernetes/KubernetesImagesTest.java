package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KubernetesImagesTest {
  @TempDir Path directory;

  @Test
  void batchesOnlySelectedLocalBootImages() {
    final String account = "simplematch/account-service:verification-local";
    final String risk = "simplematch/risk-service:verification-local";
    final String matching = "simplematch-matching:verification-local";
    final String unified = "simplematch/unified-market-data:verification-local";
    final String postgres = "postgres@sha256:" + "a".repeat(64);
    final var selected = List.of(postgres, matching, account, risk, unified);
    final var bootImages = Set.of(account, risk, "simplematch/query-service:verification-local");

    assertEquals(List.of(List.of(postgres), List.of(matching), List.of(unified),
        List.of(account, risk)), KubernetesImages.importBatches(selected, bootImages));
    assertEquals(selected.stream().map(List::of).toList(),
        KubernetesImages.importBatches(selected, Set.of()));
  }

  @Test
  void onlySelectsWorkersBelongingToTheOwnedKindCluster() throws Exception {
    final var nativeNodes =
        List.of("run-control-plane", "run-worker", "run-worker2", "run-worker3");
    try (var api = new KubernetesApiFixture(directory)) {
      nodes(api, "run-worker3");
      final var client = api.client();
      assertEquals(List.of("run-worker", "run-worker2", "run-worker3"),
          KubernetesImages.workerNodes(client, nativeNodes));

      nodes(api, "foreign-worker");
      assertThrows(IllegalStateException.class,
          () -> KubernetesImages.workerNodes(client, nativeNodes));
    }
  }

  private static void nodes(KubernetesApiFixture api, String thirdWorker) throws Exception {
    api.put("/api/v1/nodes", Map.of("apiVersion", "v1", "kind", "NodeList", "items", List.of(
        node("run-control-plane", Map.of("simplematch.io/node-pool", "control-plane",
            "node-role.kubernetes.io/control-plane", "")),
        worker("run-worker", "0"),
        worker("run-worker2", "1"),
        worker(thirdWorker, "2"))));
  }

  private static Map<String, Object> worker(String name, String slot) {
    return node(name, Map.of("simplematch.io/node-pool", "local-resilience",
        "simplematch.io/worker-slot", slot));
  }

  private static Map<String, Object> node(String name, Map<String, String> labels) {
    return Map.of("apiVersion", "v1", "kind", "Node",
        "metadata", Map.of("name", name, "labels", labels));
  }
}
