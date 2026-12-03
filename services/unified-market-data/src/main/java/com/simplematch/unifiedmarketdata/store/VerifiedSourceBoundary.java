package com.simplematch.unifiedmarketdata.store;

import java.util.Arrays;
import java.util.Objects;
import org.apache.kafka.common.Uuid;

/**
 * Opaque identity of the verified five retained Kafka Open Barriers and source topic instances.
 *
 * <p>Initial pinning additionally requires empty event logs; replacement requires a complete
 * retained-history capture and atomic replay. PostgreSQL pinning accepts this value, never a
 * caller-supplied generation identity alone.
 */
public final class VerifiedSourceBoundary {
  private final JdbcUnifiedSourceLedger.Generation generation;
  private final String matchingImageDigest;
  private final long[] openBarrierOffsets;
  private final Uuid commandsTopicId;
  private final Uuid eventsTopicId;
  private final byte[] openBarriersSha256;

  VerifiedSourceBoundary(JdbcUnifiedSourceLedger.Generation generation,
      String matchingImageDigest, long[] openBarrierOffsets,
      Uuid commandsTopicId, Uuid eventsTopicId, byte[] openBarriersSha256) {
    this.generation = Objects.requireNonNull(generation, "generation");
    this.matchingImageDigest = requireImageDigest(matchingImageDigest);
    this.openBarrierOffsets = requireFiveInitialOffsets(openBarrierOffsets);
    this.commandsTopicId = requireTopicId(commandsTopicId, "matching.commands");
    this.eventsTopicId = requireTopicId(eventsTopicId, "matching.events");
    this.openBarriersSha256 = requireFingerprint(openBarriersSha256);
  }

  /** Exact session, artifact, routing and generation proved by Kafka. */
  public JdbcUnifiedSourceLedger.Generation generation() {
    return generation;
  }

  /** Matching image digest asserted by each of the five retained Open Barriers. */
  public String matchingImageDigest() {
    return matchingImageDigest;
  }

  /** Returns a defensive copy of the five verified physical Open Barrier offsets. */
  public long[] openBarrierOffsets() {
    return openBarrierOffsets.clone();
  }

  /** Broker-owned immutable identity of the verified command topic instance. */
  public Uuid commandsTopicId() {
    return commandsTopicId;
  }

  /** Broker-owned immutable identity of the verified event topic instance. */
  public Uuid eventsTopicId() {
    return eventsTopicId;
  }

  /** SHA-256 of all five raw Open Barrier keys and values, in partition order. */
  public byte[] openBarriersSha256() {
    return openBarriersSha256.clone();
  }

  private static Uuid requireTopicId(Uuid value, String topic) {
    final Uuid id = Objects.requireNonNull(value, topic + " Kafka topic ID");
    if (Uuid.ZERO_UUID.equals(id) || id.toString().length() != 22) {
      throw new IllegalArgumentException("Unverified Kafka topic instance: " + topic);
    }
    return id;
  }

  private static String requireImageDigest(String value) {
    if (value == null || !value.matches("sha256:[0-9a-f]{64}")) {
      throw new IllegalArgumentException("Invalid Matching image digest");
    }
    return value;
  }

  private static long[] requireFiveInitialOffsets(long[] offsets) {
    if (offsets == null || offsets.length != 5
        || Arrays.stream(offsets).anyMatch(offset -> offset != 0)) {
      throw new IllegalArgumentException("Unproven retained five-partition Open Barrier boundary");
    }
    return offsets.clone();
  }

  private static byte[] requireFingerprint(byte[] value) {
    if (value == null || value.length != 32) {
      throw new IllegalArgumentException("Five retained Open Barrier identities require SHA-256");
    }
    return value.clone();
  }
}
