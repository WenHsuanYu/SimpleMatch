package com.simplematch.marketdata.store;

import java.util.Arrays;
import java.util.Objects;
import org.apache.kafka.common.Uuid;

/**
 * Opaque identity of the verified retained Kafka Open Barriers and source topic instances.
 *
 * <p>Initial pinning additionally requires empty event logs. Restart reconciles retained
 * history with the durable generation. PostgreSQL pinning accepts this value, never a
 * caller-supplied generation identity alone.
 */
public final class VerifiedSourceBoundary {
  private final JdbcSourceLedger.Generation generation;
  private final String matchingImageDigest;
  private final TopicInstances topicInstances;
  private final OpenBarrierProof openBarriers;

  VerifiedSourceBoundary(
      JdbcSourceLedger.Generation generation,
      String matchingImageDigest,
      TopicInstances topicInstances,
      OpenBarrierProof openBarriers) {
    this.generation = Objects.requireNonNull(generation, "generation");
    this.matchingImageDigest = requireImageDigest(matchingImageDigest);
    this.topicInstances = Objects.requireNonNull(topicInstances, "topic instances");
    this.openBarriers = Objects.requireNonNull(openBarriers, "open barriers");
    requireInitialOffsets(openBarriers.offsets, generation.partitionCount());
  }

  /** Broker-owned immutable topic IDs for matching.commands and matching.events. */
  record TopicInstances(Uuid commands, Uuid events) {
    TopicInstances {
      commands = requireTopicId(commands, "matching.commands");
      events = requireTopicId(events, "matching.events");
    }
  }

  /** Verified physical Open Barrier offsets and combined SHA-256 fingerprint. */
  static final class OpenBarrierProof {
    private final long[] offsets;
    private final byte[] sha256;

    OpenBarrierProof(long[] offsets, byte[] sha256) {
      if (offsets == null) {
        throw new IllegalArgumentException("Unproven retained Open Barrier boundary");
      }
      this.offsets = offsets.clone();
      this.sha256 = requireFingerprint(sha256);
    }

    long[] offsets() {
      return offsets.clone();
    }

    byte[] sha256() {
      return sha256.clone();
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof OpenBarrierProof that)) {
        return false;
      }
      return Arrays.equals(offsets, that.offsets) && Arrays.equals(sha256, that.sha256);
    }

    @Override
    public int hashCode() {
      return 31 * Arrays.hashCode(offsets) + Arrays.hashCode(sha256);
    }
  }

  /** Exact session, artifact, routing and generation proved by Kafka. */
  public JdbcSourceLedger.Generation generation() {
    return generation;
  }

  /** Matching image digest asserted by each of the retained Open Barriers. */
  public String matchingImageDigest() {
    return matchingImageDigest;
  }

  /** Returns a defensive copy of the verified physical Open Barrier offsets. */
  public long[] openBarrierOffsets() {
    return openBarriers.offsets();
  }

  /** Broker-owned immutable identity of the verified command topic instance. */
  public Uuid commandsTopicId() {
    return topicInstances.commands();
  }

  /** Broker-owned immutable identity of the verified event topic instance. */
  public Uuid eventsTopicId() {
    return topicInstances.events();
  }

  /** SHA-256 of all raw Open Barrier keys and values, in partition order. */
  public byte[] openBarriersSha256() {
    return openBarriers.sha256();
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

  private static void requireInitialOffsets(long[] offsets, int partitionCount) {
    if (offsets == null || offsets.length != partitionCount
        || Arrays.stream(offsets).anyMatch(offset -> offset != 0)) {
      throw new IllegalArgumentException("Unproven retained Open Barrier boundary");
    }
  }

  private static byte[] requireFingerprint(byte[] value) {
    if (value == null || value.length != 32) {
      throw new IllegalArgumentException("Retained Open Barrier identities require SHA-256");
    }
    return value.clone();
  }
}
