package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.marketreference.InstrumentRef;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.RoutingAssignment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class KubernetesInputTest {
  private final Path manifest =
      Path.of(
          System.getProperty("verificationRepoRoot"),
          "tools/market-reference-builder/config/market-reference/approved/2026-08-17/"
              + "market_reference.json");
  private final Path localManifest = Path.of(
      System.getProperty("verificationRepoRoot"),
      "config/market-reference/approved/local/2026-08-17/market_reference.json");

  @Test
  void rejectsArchivedStandardDeliveryAsCurrentLocalInput() {
    assertThrows(IllegalArgumentException.class, () ->
        KubernetesInput.load(manifest, LocalDate.parse("2026-08-17")));
  }

  @Test
  void acceptsOnlyTheSelectedLocalTopology() throws Exception {
    assertEquals(5, KubernetesInput.load(localManifest, LocalDate.parse("2026-08-17"),
        MatchingTopologyProfile.LOCAL_5_400).artifact().artifact()
        .routingPolicy().partitionCount());
  }

  @Test
  void plansEveryActualOwnerInEachBoundedStressWaveWithoutTheRecoveryInstrument()
      throws Exception {
    final var artifact = KubernetesInput.load(localManifest, LocalDate.parse("2026-08-17"))
        .artifact().artifact();
    final var excluded = artifact.routingPolicy().assignments().stream()
        .filter(value -> "XTAI".equals(value.instrument().venueMic()))
        .findFirst().orElseThrow().instrument();
    final UUID account = UUID.randomUUID();
    final var orders = KubernetesFiveOwnerStress.plan(artifact, account, "fixture", excluded);
    assertEquals(50, orders.size());
    assertEquals(50L, orders.stream().map(value -> value.order().clOrdId()).distinct().count());
    assertEquals(50L, orders.stream().map(value -> value.order().symbol()).distinct().count());
    final var routes = artifact.routingPolicy().assignments().stream().collect(
        Collectors.toMap(RoutingAssignment::instrument, RoutingAssignment::partitionId));
    for (int index = 0; index < orders.size(); index++) {
      final var selected = orders.get(index);
      final var order = selected.order();
      assertEquals(index % 5, selected.partition());
      assertEquals(account, order.accountId());
      assertNotEquals(excluded.symbol(), order.symbol());
      assertEquals(selected.partition(), routes.get(
          new InstrumentRef("XTAI", order.symbol())));
    }
  }

  @Test
  void refusesRequestedDayThatDiffersFromApprovedDelivery() {
    assertThrows(IllegalArgumentException.class,
        () -> KubernetesInput.load(localManifest, LocalDate.parse("2026-08-18")));
  }

  @Test
  void rawArtifactPreservesItsValidatedSnapshot(
      @org.junit.jupiter.api.io.TempDir Path temporary) throws Exception {
    final Path approved = localManifest.getParent();
    final Path selected = temporary.resolve("market_reference.json");
    final Path checksum = temporary.resolve("market_reference.sha256");
    Files.copy(approved.resolve(selected.getFileName()), selected);
    Files.copy(approved.resolve(checksum.getFileName()), checksum);
    final byte[] original = Files.readAllBytes(selected);
    final var day = LocalDate.parse("2026-08-17");
    final var input = KubernetesInput.load(selected, day);
    assertEquals(Files.readString(checksum).trim(),
        input.artifact().identity().contentSha256());
    assertEquals(day, input.artifact().identity().tradingDay());
    assertArrayEquals(original, input.artifactBytes());
    input.artifactBytes()[0] = 0;
    assertArrayEquals(original, input.artifactBytes());
    assertThrows(IllegalArgumentException.class, () -> KubernetesInput.load(
        selected, day.plusDays(1)));
    Files.writeString(checksum, "\u0000" + input.artifact().identity().contentSha256());
    assertThrows(IllegalArgumentException.class, () -> KubernetesInput.load(selected, day));
    Files.writeString(checksum, "0".repeat(64));
    assertThrows(IllegalArgumentException.class, () -> KubernetesInput.load(selected, day));
    assertArrayEquals(original, input.artifactBytes());
    Files.writeString(checksum, input.artifact().identity().contentSha256());
    Files.writeString(selected, "tampered");
    assertThrows(IllegalArgumentException.class, () -> KubernetesInput.load(selected, day));
    assertArrayEquals(original, input.artifactBytes());
  }

}
