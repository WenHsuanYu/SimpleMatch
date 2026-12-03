package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class KubernetesImageLoadingTest {
  @TempDir Path temporary;

  @Test
  void imageExecutionProbeHasBoundedMemoryForTheRunOwnedBudget() {
    final var pod = KubernetesDocuments.imageProbe("image-probe-1", "worker-1",
        "simplematch/risk-service:test", List.of("java", "-version"));
    final var container = pod.at("/spec/containers/0");
    assertEquals("128Mi", container.at("/resources/requests/memory").asText());
    assertEquals("512Mi", container.at("/resources/limits/memory").asText());
    assertEquals("image-probe-1", pod.at("/metadata/name").asText());
  }

  @Test
  void cnbJavaImageProbeHasRoomForPaketoFixedJvmMemoryRegions() {
    final var pod = KubernetesDocuments.imageProbe("image-probe-2", "worker-1",
        "simplematch/account-service:test",
        List.of("/cnb/lifecycle/launcher", "--", "java", "-version"));
    final var container = pod.at("/spec/containers/0");
    assertEquals("128Mi", container.at("/resources/requests/memory").asText());
    assertEquals("1Gi", container.at("/resources/limits/memory").asText());
    assertEquals("500m", container.at("/resources/limits/cpu").asText());
  }

  @Test
  void dedicatedUnifiedImageProbeStartsTemurinJavaInsteadOfNoopShell() {
    final var command = KubernetesDocuments.executionProbeCommand(
        "simplematch/unified-market-data:local");
    assertEquals(List.of("/opt/java/openjdk/bin/java", "-version"), command);
    final var pod = KubernetesDocuments.imageProbe("image-probe-umd", "worker-1",
        "simplematch/unified-market-data:local", command);
    assertEquals("/opt/java/openjdk/bin/java",
        pod.at("/spec/containers/0/command/0").asText());
    assertEquals("-version", pod.at("/spec/containers/0/command/1").asText());
    assertEquals(List.of("/cnb/lifecycle/launcher", "--", "java", "-version"),
        KubernetesDocuments.executionProbeCommand("simplematch/account-service:local"));
    assertEquals(List.of("/bin/sh", "-c", "true"),
        KubernetesDocuments.executionProbeCommand("eclipse-temurin:25-jre"));
  }

  @Test
  void selectsOnlyTheThreeMatchingWorkloadNodes() throws Exception {
    try (var api = new KubernetesApiFixture(temporary)) {
      api.put("/api/v1/nodes", Map.of("apiVersion", "v1", "kind", "NodeList", "items",
          List.of(node("control", "control-plane"), node("worker-2", "local-resilience"),
              node("worker-1", "local-resilience"), node("worker-3", "local-resilience"))));
      assertEquals(List.of("worker-1", "worker-2", "worker-3"),
          KubernetesImages.workerNodes(api.client()));
    }
  }

  @Test
  void storesLargeArchivesInTheRunEvidenceDirectoryInsteadOfCoordinationTmpfs()
      throws Exception {
    final Path root = Path.of(System.getProperty("verificationRepoRoot"));
    final Path evidence = Files.createTempDirectory(Files.createDirectories(root.resolve("out")),
        "image-archive-test-");
    try {
      final var docker = new DockerContext("desktop-linux");
      final var settings = new KubernetesSettings(root, evidence, temporary,
          LocalDate.of(2026, 8, 17), evidence, "test", KindMode.DISPOSABLE,
          false, docker, "risk-command",
          com.simplematch.marketreference.MatchingTopologyProfile.STANDARD_15_150);
      final var kind = new KindEnvironment(settings,
          new VerificationContext("test-run-12345", evidence), new DockerIdentity(docker, "test"));
      final Path archive = kind.temporaryImageArchive();
      try {
        assertEquals(evidence, archive.getParent());
        assertTrue(Files.isRegularFile(archive));
      } finally {
        Files.deleteIfExists(archive);
      }
    } finally {
      Files.delete(evidence);
    }
  }

  private static Map<String, Object> node(String name, String pool) {
    return Map.of("metadata", Map.of("name", name,
        "labels", Map.of("simplematch.io/node-pool", pool)));
  }
}
