package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.simplematch.marketreference.MatchingTopologyProfile;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class KubernetesMarketDataPressureRecoveryTest {
  private static final MatchingTopologyProfile STANDARD =
      MatchingTopologyProfile.STANDARD_15_150;

  @Test
  void retainedIntentMustBeObservedInNewGenerationRatherThanOnlyInUnion() {
    var first = intent("01", "0a09", 1);
    var second = intent("02", "0a0a", 2);
    int partition = KubernetesMarketDataPublicationOracle.partition(first.key(), STANDARD);
    assertEquals(12, partition);
    var oracle = Map.of(first.id(), first, second.id(), second);
    var records = List.of(record(first, partition, 0), record(second, partition, 1));
    var boundary = Map.of(partition, 1L);
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataPublicationOracle.requireCoverage(
            oracle, records, boundary, STANDARD));
    KubernetesMarketDataPublicationOracle.requireCoverage(
        oracle,
        List.of(
            record(first, partition, 0), record(second, partition, 1), record(first, partition, 2)),
        boundary, STANDARD);
  }

  @Test
  void coverageRejectsChangedBytesAndWrongPartition() {
    var intent = intent("01", "0a09", 1);
    int partition = KubernetesMarketDataPublicationOracle.partition(intent.key(), STANDARD);
    var oracle = Map.of(intent.id(), intent);
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataPublicationOracle.requireCoverage(
                oracle,
                List.of(
                    new KubernetesMarketDataPressureRecovery.Publication(
                        intent.id(), intent.key(), "0a0a", partition, 0)),
                Map.of(partition, 0L), STANDARD));
    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataPublicationOracle.requireCoverage(
                oracle, List.of(record(intent, partition + 1, 0)),
                Map.of(partition + 1, 0L), STANDARD));
  }

  @Test
  void normalFirstDeliveryMustFollowInstrumentSequenceButRecoveryCopyMayRepeat() {
    final var first = intent("01", "0a09", 1);
    final var second = intent("02", "0a0a", 2);
    final int partition = KubernetesMarketDataPublicationOracle.partition(first.key(), STANDARD);
    final var expected = Map.of(first.id(), first, second.id(), second);
    final var oldBoundary = Map.of(partition, 2L);
    final var recoveryBoundary = Map.of(partition, 3L);
    final var normal = List.of(record(first, partition, 0), record(second, partition, 1));
    KubernetesMarketDataPublicationOracle.requireNormalOrder(
        expected, normal, oldBoundary, recoveryBoundary, STANDARD);
    KubernetesMarketDataPublicationOracle.requireNormalOrder(
        expected, List.of(record(first, partition, 0), record(second, partition, 1),
            record(first, partition, 2)), oldBoundary, recoveryBoundary, STANDARD);
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataPublicationOracle.requireNormalOrder(
            expected, List.of(record(second, partition, 0), record(first, partition, 1)),
            oldBoundary, recoveryBoundary, STANDARD));
  }

  @Test
  void binaryFramePreservesProtobufNewlineTabAndNonUtf8AndRejectsCorruption() throws Exception {
    final var intent = intent("090a00ff" + "11".repeat(28), "0a0900ff", 1);
    final int partition = KubernetesMarketDataPublicationOracle.partition(intent.key(), STANDARD);
    final var frame = new ByteArrayOutputStream();
    frame.write(("Partition:" + partition + "\tOffset:7\tid:").getBytes(StandardCharsets.UTF_8));
    frame.write(HexFormat.of().parseHex(intent.id()));
    frame.write(("\t" + intent.key() + "\t").getBytes(StandardCharsets.UTF_8));
    frame.write(HexFormat.of().parseHex(intent.payload()));
    frame.write('\n');
    final byte[] bytes = frame.toByteArray();
    final var oracle = Map.of(intent.id(), intent);
    assertEquals(
        List.of(record(intent, partition, 7)),
        KubernetesMarketDataPublicationOracle.parseFrames(
            bytes, oracle, partition, 7, 1, STANDARD));
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataPublicationOracle.parseFrames(
            bytes, oracle, partition, 6, 1, STANDARD));
    final byte[] changed = bytes.clone();
    changed[changed.length - 2] ^= 1;
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataPublicationOracle.parseFrames(
            changed, oracle, partition, 7, 1, STANDARD));
    assertThrows(
        AssertionError.class,
        () -> KubernetesMarketDataPublicationOracle.parseFrames(
            bytes, oracle, partition, 7, 2, STANDARD));
  }

  private static KubernetesMarketDataPressureRecovery.Intent intent(
      String id, String payload, long sequence) {
    return new KubernetesMarketDataPressureRecovery.Intent(
        id, "source" + id, "XTAI:2330", payload, sequence, 10 + sequence, "hash" + id, 100);
  }

  @Test
  void anyOldIncarnationOrUnattributedProjectionTaskBlocksFence() throws Exception {
    final var json = new ObjectMapper();
    final var oldIds = Set.of("old");
    assertTrue(
        KubernetesMarketDataWriterFence.blocksFence(
            json.readTree(
                """
                {"id":"old","metadata":{"name":"unexpected"},"labels":{"io.kubernetes.pod.namespace":"other"}}
                """),
            oldIds,
            "owned"));
    assertTrue(
        KubernetesMarketDataWriterFence.blocksFence(
            json.readTree(
                """
                {"id":"replacement","metadata":{"name":"market-data-projection"},
                  "labels":{"io.kubernetes.pod.namespace":"owned"}}
                """),
            oldIds,
            "owned"));
    assertTrue(
        KubernetesMarketDataWriterFence.blocksFence(
            json.readTree(
                """
                {"id":"unknown","metadata":{"name":"market-data-projection"}}
                """),
            oldIds,
            "owned"));
    assertFalse(
        KubernetesMarketDataWriterFence.blocksFence(
            json.readTree(
                """
                {"id":"critical","metadata":{"name":"risk-service"},"labels":{"io.kubernetes.pod.namespace":"owned"}}
                """),
            oldIds,
            "owned"));
    assertFalse(
        KubernetesMarketDataWriterFence.blocksFence(
            json.readTree(
                """
                {"id":"unrelated","metadata":{"name":"market-data-projection"},"labels":{"io.kubernetes.pod.namespace":"other"}}
                """),
            oldIds,
            "owned"));
  }

  private static KubernetesMarketDataPressureRecovery.Publication record(
      KubernetesMarketDataPressureRecovery.Intent intent, int partition, long offset) {
    return new KubernetesMarketDataPressureRecovery.Publication(
        intent.id(), intent.key(), intent.payload(), partition, offset);
  }
}
