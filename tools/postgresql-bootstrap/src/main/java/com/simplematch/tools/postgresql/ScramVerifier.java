package com.simplematch.tools.postgresql;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import org.postgresql.util.PasswordUtil;

/** Computes PostgreSQL SCRAM-SHA-256 verifiers locally, with JDBC's SASLprep handling. */
final class ScramVerifier {
  private static final int ITERATIONS = 4096;
  private static final SecureRandom RANDOM = new SecureRandom();

  private ScramVerifier() {}

  static String generate(char[] password) {
    final byte[] salt = new byte[16];
    RANDOM.nextBytes(salt);
    // pgJDBC deliberately clears the input char[]; retain the caller's buffer for re-entry checks.
    return PasswordUtil.encodeScramSha256(password.clone(), ITERATIONS, salt);
  }

  static void requireDistinct(Iterable<char[]> passwords) {
    final byte[] commonSalt = new byte[16];
    RANDOM.nextBytes(commonSalt);
    final var verifiers = new HashSet<String>();
    try {
      for (var password : passwords) {
        // The common salt makes SASLprep-equivalent credentials compare identically.
        final String verifier = PasswordUtil.encodeScramSha256(
            password.clone(), ITERATIONS, commonSalt);
        if (!verifiers.add(verifier)) {
          throw new IllegalArgumentException("Duplicate bootstrap principal credential");
        }
      }
    } finally {
      Arrays.fill(commonSalt, (byte) 0);
    }
  }

  static boolean matches(char[] password, String encoded) {
    if (encoded == null || !encoded.startsWith("SCRAM-SHA-256$")) {
      return false;
    }
    final String[] parts = encoded.split("\\$", -1);
    if (parts.length != 3) {
      return false;
    }
    final String[] saltParts = parts[1].split(":", -1);
    if (saltParts.length != 2 || !"4096".equals(saltParts[0])) {
      return false;
    }
    try {
      final byte[] salt = Base64.getDecoder().decode(saltParts[1]);
      if (salt.length != 16) {
        return false;
      }
      final byte[] expected = PasswordUtil.encodeScramSha256(password.clone(), ITERATIONS, salt)
          .getBytes(StandardCharsets.US_ASCII);
      final byte[] actual = encoded.getBytes(StandardCharsets.US_ASCII);
      return MessageDigest.isEqual(expected, actual);
    } catch (IllegalArgumentException exception) {
      return false;
    }
  }
}
