package com.simplematch.quickfixgateway.matching;

import java.util.Arrays;
import java.util.Objects;

/**
 * Immutable delivery carrier crossing the Kafka-to-matching seam.
 *
 * <p>Pairs exact raw inbox evidence (event ID, payload SHA-256, raw Kafka value bytes) with the
 * decoded {@link FinalMatchingEvent} domain model so downstream persistence and planning never
 * depend on Protobuf types.
 */
public final class FinalMatchingEventDelivery {
  private static final int EVENT_ID_BYTES = 20;
  private static final int SHA256_BYTES = 32;

  private final int sourcePartition;
  private final InboxEvidence inboxEvidence;
  private final FinalMatchingEvent event;

  /** Creates a verified final-event delivery from raw inbox evidence and decoded domain facts. */
  public FinalMatchingEventDelivery(
      int sourcePartition, InboxEvidence inboxEvidence, FinalMatchingEvent event) {
    if (sourcePartition < 0) {
      throw new IllegalArgumentException("sourcePartition must be nonnegative");
    }
    this.sourcePartition = sourcePartition;
    this.inboxEvidence = Objects.requireNonNull(inboxEvidence, "inboxEvidence");
    this.event = Objects.requireNonNull(event, "event");
  }

  /** Returns the event's declared source Matching partition. */
  public int sourcePartition() {
    return sourcePartition;
  }

  /** Returns the exact raw inbox evidence associated with this event. */
  public InboxEvidence inboxEvidence() {
    return inboxEvidence;
  }

  /** Returns a defensive copy of the 20-byte deterministic event identity. */
  public byte[] eventIdBytes() {
    return inboxEvidence.eventIdBytes();
  }

  /** Returns a defensive copy of the 32-byte raw-payload SHA-256 digest. */
  public byte[] payloadSha256() {
    return inboxEvidence.payloadSha256();
  }

  /** Returns a defensive copy of the exact Kafka record value bytes. */
  public byte[] rawPayload() {
    return inboxEvidence.rawPayload();
  }

  /** Returns the decoded domain event facts. */
  public FinalMatchingEvent event() {
    return event;
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    }
    if (!(other instanceof FinalMatchingEventDelivery that)) {
      return false;
    }
    return sourcePartition == that.sourcePartition
        && inboxEvidence.equals(that.inboxEvidence)
        && event.equals(that.event);
  }

  @Override
  public int hashCode() {
    return Objects.hash(sourcePartition, inboxEvidence, event);
  }

  /** Immutable raw Kafka-inbox evidence (event identity, SHA-256 digest, and exact bytes). */
  public static final class InboxEvidence {
    private final byte[] eventIdBytes;
    private final byte[] payloadSha256;
    private final byte[] rawPayload;

    /** Defensively copies and validates the raw inbox evidence byte arrays. */
    public InboxEvidence(byte[] eventIdBytes, byte[] payloadSha256, byte[] rawPayload) {
      this.eventIdBytes = requireFixedBytes(eventIdBytes, EVENT_ID_BYTES, "eventIdBytes");
      this.payloadSha256 = requireFixedBytes(payloadSha256, SHA256_BYTES, "payloadSha256");
      this.rawPayload = Objects.requireNonNull(rawPayload, "rawPayload").clone();
    }

    /** Returns a defensive copy of the 20-byte deterministic event identity. */
    public byte[] eventIdBytes() {
      return eventIdBytes.clone();
    }

    /** Returns a defensive copy of the 32-byte raw-payload SHA-256 digest. */
    public byte[] payloadSha256() {
      return payloadSha256.clone();
    }

    /** Returns a defensive copy of the exact Kafka record value bytes. */
    public byte[] rawPayload() {
      return rawPayload.clone();
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof InboxEvidence that)) {
        return false;
      }
      return Arrays.equals(eventIdBytes, that.eventIdBytes)
          && Arrays.equals(payloadSha256, that.payloadSha256)
          && Arrays.equals(rawPayload, that.rawPayload);
    }

    @Override
    public int hashCode() {
      int result = Arrays.hashCode(eventIdBytes);
      result = 31 * result + Arrays.hashCode(payloadSha256);
      result = 31 * result + Arrays.hashCode(rawPayload);
      return result;
    }

    private static byte[] requireFixedBytes(byte[] value, int expectedLength, String name) {
      final byte[] copy = Objects.requireNonNull(value, name).clone();
      if (copy.length != expectedLength) {
        throw new IllegalArgumentException(
            name + " must contain exactly " + expectedLength + " bytes");
      }
      return copy;
    }
  }
}
