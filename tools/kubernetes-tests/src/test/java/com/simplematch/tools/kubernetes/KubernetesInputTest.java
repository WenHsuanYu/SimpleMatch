package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.simplematch.marketreference.MatchingTopologyProfile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

class KubernetesInputTest {
  private final Path manifest =
      Path.of(
          System.getProperty("verificationRepoRoot"),
          "tools/market-reference-builder/config/market-reference/approved/2026-08-17/"
              + "delivery/manifest.yaml");
  private final Path localManifest = Path.of(
      System.getProperty("verificationRepoRoot"),
      "config/market-reference/approved/local/2026-08-17/delivery/manifest.yaml");

  @Test
  void rejectsArchivedStandardDeliveryAsCurrentLocalInput() {
    assertThrows(IllegalArgumentException.class, () ->
        KubernetesInput.load(manifest, LocalDate.parse("2026-08-17")));
  }

  @Test
  void acceptsOnlyTheSelectedLocalTopology() throws Exception {
    Assumptions.assumeTrue(Files.isRegularFile(localManifest),
        "approved Local delivery is independently supplied");
    assertEquals(5, KubernetesInput.load(localManifest, LocalDate.parse("2026-08-17"),
        MatchingTopologyProfile.LOCAL_5_400).artifact().artifact()
        .routingPolicy().partitionCount());
  }

  @Test
  void refusesRequestedDayThatDiffersFromApprovedDelivery() {
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesInput.load(manifest, LocalDate.parse("2026-08-18")));
  }

  @Test
  void deploymentUsesTheValidatedSnapshotAfterTheInputFileChanges(
      @org.junit.jupiter.api.io.TempDir Path temporary) throws Exception {
    Assumptions.assumeTrue(Files.isRegularFile(localManifest),
        "approved Local delivery is independently supplied");
    final Path selected = temporary.resolve("delivery.yaml");
    Files.copy(localManifest, selected);
    final var input = KubernetesInput.load(selected, LocalDate.parse("2026-08-17"));
    final var validated = input.configMap();
    Files.writeString(selected, "replaced after preflight");
    assertEquals(validated, input.configMap());
    input.configMap().put("immutable", false);
    assertEquals(validated, input.configMap());
  }

}
