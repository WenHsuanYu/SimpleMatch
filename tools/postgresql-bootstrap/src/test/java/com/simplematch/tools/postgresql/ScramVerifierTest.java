package com.simplematch.tools.postgresql;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import org.junit.jupiter.api.Test;

/** Verifies that a PostgreSQL password is never required in cleartext SQL. */
class ScramVerifierTest {
  @Test
  void distinctSaltsAndPasswordVerification() {
    final char[] password = "test-only-credential-with-no-log".toCharArray();
    try {
      final String first = ScramVerifier.generate(password);
      final String second = ScramVerifier.generate(password);
      assertTrue(first.startsWith("SCRAM-SHA-256$"));
      assertNotEquals(first, second);
      assertTrue(ScramVerifier.matches(password, first));
      assertTrue(ScramVerifier.matches(password, second));
      assertFalse(first.contains(new String(password)));
      assertFalse(ScramVerifier.matches("invalid-credential".toCharArray(), first));
      assertFalse(ScramVerifier.matches(password, "SCRAM-SHA-256$0:invalid$invalid"));
    } finally {
      Arrays.fill(password, '\0');
    }
  }
}
