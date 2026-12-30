package com.simplematch.contracts;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.contracts.matching.runtime.v1.MatchingEventKey;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Pins the canonical 20-byte composite Matching event key shared with C++. */
class MatchingEventKeyTest {
  private static final UUID COMMAND_ID =
      UUID.fromString("0198a001-0000-7000-8000-000000000001");

  @Test
  void encodesBigEndianUuidFollowedByBigEndianOutputIndex() {
    assertEquals(
        "0198a00100007000800000000000000100000000",
        MatchingEventKey.hex(COMMAND_ID, 0));
    assertEquals(
        "0198a00100007000800000000000000100000002",
        MatchingEventKey.hex(COMMAND_ID, 2));
    assertEquals(20, MatchingEventKey.encode(COMMAND_ID, 0).length);
  }

  @Test
  void validatesCanonicalHexAndRejectsNegativeOutputIndex() {
    assertTrue(MatchingEventKey.isValidHex("0198a00100007000800000000000000100000000"));
    assertFalse(MatchingEventKey.isValidHex("0198A00100007000800000000000000100000000"));
    assertFalse(MatchingEventKey.isValidHex("a".repeat(64)));
    assertFalse(MatchingEventKey.isValidHex(null));
    assertThrows(IllegalArgumentException.class, () -> MatchingEventKey.encode(COMMAND_ID, -1));
  }
}
