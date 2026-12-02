package com.simplematch.marketdataprojection.unified.source;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;

/** Fixed-width rolling SHA-256 of the exact, ordered Kafka event IDs and payload hashes. */
public final class UnifiedSourceHistoryFingerprint {
  private static final int DIGEST_BYTES = 32;

  private UnifiedSourceHistoryFingerprint() {}

  /** An empty source partition has a deterministic, immutable-history prefix. */
  public static byte[] empty() {
    return new byte[DIGEST_BYTES];
  }

  /** Includes every physical record, including business duplicates and invisible mutations. */
  public static byte[] advance(byte[] previous, byte[] eventId, byte[] payloadHash) {
    requireLength(previous, "previous prefix");
    requireLength(eventId, "event ID");
    requireLength(payloadHash, "payload SHA-256");
    try {
      final MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(previous);
      digest.update(eventId);
      digest.update(payloadHash);
      return digest.digest();
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 unavailable for source history", impossible);
    }
  }

  /** Attests the exact persisted source-input provenance without changing the durable prefix. */
  public static byte[] advanceWithSourceInputOffset(
      byte[] previous, byte[] eventId, byte[] payloadHash, long sourceInputOffset) {
    requireLength(previous, "previous provenance prefix");
    requireLength(eventId, "event ID");
    requireLength(payloadHash, "payload SHA-256");
    if (sourceInputOffset < 0L) {
      throw new IllegalArgumentException("source input offset must be nonnegative");
    }
    try {
      final MessageDigest digest = MessageDigest.getInstance("SHA-256");
      digest.update(previous);
      digest.update(eventId);
      digest.update(payloadHash);
      for (int shift = 56; shift >= 0; shift -= 8) {
        digest.update((byte) (sourceInputOffset >>> shift));
      }
      return digest.digest();
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("SHA-256 unavailable for source provenance", impossible);
    }
  }

  private static void requireLength(byte[] value, String field) {
    if (Objects.requireNonNull(value, field).length != DIGEST_BYTES) {
      throw new IllegalArgumentException(field + " must contain exactly 32 bytes");
    }
  }
}
