package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.tools.kubernetes.KubernetesMarketDataPressureRecovery.Intent;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class KubernetesMarketDataPublicationOracleTest {
  private static final MatchingTopologyProfile STANDARD =
      MatchingTopologyProfile.STANDARD_15_150;

  @Test
  void localAndStandardUseIndependentKeyedBusinessTopicPartitionCounts() throws Exception {
    final String key = "XTAI:2330";
    final var local = MatchingTopologyProfile.LOCAL_5_400;
    final var standard = MatchingTopologyProfile.STANDARD_15_150;
    assertEquals(2, KubernetesMarketDataPublicationOracle.partition(key, local));
    assertEquals(12, KubernetesMarketDataPublicationOracle.partition(key, standard));
    final String id = "01".repeat(32);
    final String payload = "0a00ff";
    final var intent = new Intent(id, "source", key, payload, 1, 1, "hash", 0);
    final byte[] localFrame = frame(2, 7, id, key, payload);
    assertEquals(2, KubernetesMarketDataPublicationOracle.parseFrames(
        localFrame, Map.of(id, intent), 2, 7, 1, local).getFirst().partition());
    assertThrows(AssertionError.class, () -> KubernetesMarketDataPublicationOracle.parseFrames(
        localFrame, Map.of(id, intent), 2, 7, 1, standard));
  }

  @Test
  void acceptsRawBinaryDebeziumHeaderAndBinaryProtobufPayload() throws Exception {
    final String id = "090a00ff" + "11".repeat(28);
    final String key = "XTAI:TEST";
    final String payload = "0a0900ff0a";
    final int partition = KubernetesMarketDataPublicationOracle.partition(key, STANDARD);
    final var intent = new Intent(id, "source", key, payload, 1, 1, "hash", 0);
    final byte[] frame = frame(partition, 7, id, key, payload);

    final var publications =
        KubernetesMarketDataPublicationOracle.parseFrames(
            frame, Map.of(id, intent), partition, 7, 1, STANDARD);

    assertEquals(1, publications.size());
    assertEquals(id, publications.getFirst().id());
    assertEquals(payload, publications.getFirst().payload());
  }

  @Test
  void rejectsUnexpectedRawHeaderIdentity() throws Exception {
    final String expectedId = "01".repeat(32);
    final String unexpectedId = "02".repeat(32);
    final String key = "XTAI:TEST";
    final String payload = "0a00ff";
    final int partition = KubernetesMarketDataPublicationOracle.partition(key, STANDARD);
    final var intent = new Intent(expectedId, "source", key, payload, 1, 1, "hash", 0);

    assertThrows(
        AssertionError.class,
        () ->
            KubernetesMarketDataPublicationOracle.parseFrames(
                frame(partition, 7, unexpectedId, key, payload),
                Map.of(expectedId, intent), partition, 7, 1, STANDARD));
  }

  private static byte[] frame(int partition, long offset, String id, String key, String payload)
      throws Exception {
    final var bytes = new ByteArrayOutputStream();
    bytes.write(("Partition:" + partition + "\tOffset:" + offset + "\tid:")
        .getBytes(StandardCharsets.US_ASCII));
    bytes.write(HexFormat.of().parseHex(id));
    bytes.write('\t');
    bytes.write(key.getBytes(StandardCharsets.UTF_8));
    bytes.write('\t');
    bytes.write(HexFormat.of().parseHex(payload));
    bytes.write('\n');
    return bytes.toByteArray();
  }
}
