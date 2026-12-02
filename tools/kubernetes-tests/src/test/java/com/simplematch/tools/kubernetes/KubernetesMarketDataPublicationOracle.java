package com.simplematch.tools.kubernetes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.marketreference.MatchingTopologyProfile;
import com.simplematch.tools.kubernetes.KubernetesMarketDataPressureRecovery.Intent;
import com.simplematch.tools.kubernetes.KubernetesMarketDataPressureRecovery.Publication;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/** Checks exact Kafka publication identities, physical offsets, binary bytes and partition keys. */
final class KubernetesMarketDataPublicationOracle {
  private KubernetesMarketDataPublicationOracle() {}

  /** Parses a known sequence of raw protobuf frames without splitting binary bytes on newlines. */
  static List<Publication> parseFrames(
      byte[] bytes, Map<String, Intent> expected, int partition, long start, int count,
      MatchingTopologyProfile profile) {
    final var result = new ArrayList<Publication>();
    int position = 0;
    for (long offset = start; offset < start + count; offset++) {
      final byte[] prefix =
          ("Partition:" + partition + "\tOffset:" + offset + "\t")
              .getBytes(StandardCharsets.US_ASCII);
      position = requireBytes(bytes, position, prefix);
      // Kafka's default console formatter writes an undeserialized header as raw
      // bytes. A SHA-256 identifier may itself contain tabs, newlines or NULs.
      position = requireBytes(bytes, position, "id:".getBytes(StandardCharsets.US_ASCII));
      final int idEnd = Math.addExact(position, 32);
      assertTrue(idEnd <= bytes.length, "Truncated Kafka event identity");
      final String id = HexFormat.of().formatHex(bytes, position, idEnd);
      final var intent = expected.get(id);
      assertNotNull(intent, "Unknown or missing event identity header");
      position = requireBytes(bytes, idEnd, new byte[] {'\t'});
      position =
          requireBytes(bytes, position, (intent.key() + "\t").getBytes(StandardCharsets.UTF_8));
      position = requireBytes(bytes, position, HexFormat.of().parseHex(intent.payload()));
      position = requireBytes(bytes, position, new byte[] {'\n'});
      assertEquals(partition(intent.key(), profile), partition);
      result.add(new Publication(intent.id(), intent.key(), intent.payload(), partition, offset));
    }
    assertEquals(bytes.length, position, "Unexpected trailing Kafka bytes");
    return List.copyOf(result);
  }

  private static int requireBytes(byte[] input, int start, byte[] expected) {
    final int end = Math.addExact(start, expected.length);
    assertTrue(start >= 0 && end <= input.length, "Truncated Kafka record");
    assertTrue(
        Arrays.equals(input, start, end, expected, 0, expected.length),
        "Kafka record bytes differ");
    return end;
  }

  static void requireCoverage(
      Map<String, Intent> intents, List<Publication> records, Map<Integer, Long> boundary,
      MatchingTopologyProfile profile) {
    assertTrue(
        covered(intents, records, boundary, profile),
        "New capture did not deliver every retained intent");
  }

  static boolean covered(
      Map<String, Intent> intents, List<Publication> records, Map<Integer, Long> boundary,
      MatchingTopologyProfile profile) {
    final var seen = new HashSet<String>();
    for (var record : records) {
      final var intent = intents.get(record.id());
      assertNotNull(intent, "Unexpected intent");
      assertEquals(intent.key(), record.key());
      assertEquals(intent.payload(), record.payload());
      assertEquals(partition(intent.key(), profile), record.partition());
      final Long start = boundary.get(record.partition());
      assertNotNull(start, "Missing capture boundary");
      if (record.offset() >= start) {
        seen.add(record.id());
      }
    }
    return intents.keySet().equals(seen);
  }

  /** First deliveries must retain per-instrument sequence, excluding retained replay copies. */
  static void requireNormalOrder(
      Map<String, Intent> expected,
      List<Publication> records,
      Map<Integer, Long> oldBoundary,
      Map<Integer, Long> recoveryBoundary,
      MatchingTopologyProfile profile) {
    final var seen = new HashSet<String>();
    final var sequences = new HashMap<String, Long>();
    for (var record : records) {
      final var intent = expected.get(record.id());
      assertNotNull(intent);
      assertEquals(partition(intent.key(), profile), record.partition());
      if (seen.add(record.id())) {
        final long previous = sequences.getOrDefault(intent.key(), 0L);
        if (record.offset() < oldBoundary.get(record.partition())
            || record.offset() >= recoveryBoundary.get(record.partition())) {
          assertEquals(previous + 1, intent.sequence(), "Normal first-delivery order");
        }
        sequences.put(intent.key(), Math.max(previous, intent.sequence()));
      }
    }
  }

  /** Kafka's default keyed partition routing, using the canonical UTF-8 key. */
  static int partition(String key, MatchingTopologyProfile profile) {
    final byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
    final int multiplier = 0x5bd1e995;
    int hash = 0x9747b28c ^ bytes.length;
    int index = 0;
    for (; index + 4 <= bytes.length; index += 4) {
      int word =
          (bytes[index] & 0xff)
              | ((bytes[index + 1] & 0xff) << 8)
              | ((bytes[index + 2] & 0xff) << 16)
              | ((bytes[index + 3] & 0xff) << 24);
      word *= multiplier;
      word ^= word >>> 24;
      hash = (hash * multiplier) ^ (word * multiplier);
    }
    int tail = 0;
    for (int i = index; i < bytes.length; i++) {
      tail |= (bytes[i] & 0xff) << (8 * (i - index));
    }
    if (index < bytes.length) {
      hash = (hash ^ tail) * multiplier;
    }
    hash ^= hash >>> 13;
    hash *= multiplier;
    hash ^= hash >>> 15;
    return (hash & Integer.MAX_VALUE) % profile.partitionCount();
  }
}
