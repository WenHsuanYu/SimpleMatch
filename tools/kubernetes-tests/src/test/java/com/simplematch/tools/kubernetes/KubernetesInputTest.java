package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.simplematch.marketreference.InstrumentRef;
import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.marketreference.RoutingAssignment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.UUID;
import java.util.stream.Collectors;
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
  void plansEveryActualOwnerInEachBoundedStressWaveWithoutTheRecoveryInstrument()
      throws Exception {
    final var artifact = KubernetesInput.load(localManifest, LocalDate.parse("2026-08-17"))
        .artifact().artifact();
    final var excluded = artifact.routingPolicy().assignments().stream()
        .filter(value -> "XTAI".equals(value.instrument().venueMic()))
        .findFirst().orElseThrow().instrument();
    final UUID account = UUID.randomUUID();
    final var orders = KubernetesFiveOwnerStress.plan(artifact, account, "fixture", excluded);
    assertEquals(250, orders.size());
    assertEquals(250L, orders.stream().map(value -> value.order().clOrdId()).distinct().count());
    assertEquals(250L, orders.stream().map(value -> value.order().symbol()).distinct().count());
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
