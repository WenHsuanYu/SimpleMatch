package com.simplematch.contracts.matching.runtime.v1;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Canonical 20-byte composite key for every Matching output event and trade.
 *
 * <p>Layout: {@code CommandID (16-byte big-endian UUID) || OutputIndex (4-byte big-endian uint32)}.
 * A {@code TradeExecuted} event reuses its {@code MatchingEventKey} directly as its trade identity.
 */
public final class MatchingEventKey {
  /** Exact length of the binary composite key in bytes. */
  public static final int BYTE_LENGTH = 20;

  /** Exact length of the lowercase hexadecimal text representation. */
  public static final int HEX_LENGTH = 40;

  private static final Pattern CANONICAL_HEX = Pattern.compile("[0-9a-f]{40}");

  private MatchingEventKey() {}

  /** Encodes {@code (commandId, outputIndex)} into the canonical 20-byte big-endian key. */
  public static byte[] encode(UUID commandId, int outputIndex) {
    Objects.requireNonNull(commandId, "commandId");
    if (outputIndex < 0) {
      throw new IllegalArgumentException("outputIndex must not be negative");
    }
    return ByteBuffer.allocate(BYTE_LENGTH)
        .putLong(commandId.getMostSignificantBits())
        .putLong(commandId.getLeastSignificantBits())
        .putInt(outputIndex)
        .array();
  }

  /** Encodes {@code (commandId, outputIndex)} as lowercase 40-character hexadecimal text. */
  public static String hex(UUID commandId, int outputIndex) {
    return HexFormat.of().formatHex(encode(commandId, outputIndex));
  }

  /** Returns whether {@code value} is a canonical 40-character lowercase hexadecimal event key. */
  public static boolean isValidHex(String value) {
    return value != null && CANONICAL_HEX.matcher(value).matches();
  }
}
