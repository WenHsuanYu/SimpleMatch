package com.simplematch.quickfixgateway.fix;

import com.simplematch.quickfixgateway.wal.FixSessionIdentity;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Objects;
import org.bouncycastle.crypto.generators.Argon2BytesGenerator;
import org.bouncycastle.crypto.params.Argon2Parameters;
import quickfix.SessionID;

/** Owns one provisioned FIX identity, Argon2id credential hash, and its Client reference. */
public final class FixCounterparty {
  private static final int SALT_BYTES = 16;
  private static final int HASH_BYTES = 32;
  private static final int ARGON2_MEMORY_KB = 19_456;
  private static final int ARGON2_ITERATIONS = 2;
  private static final int ARGON2_PARALLELISM = 1;
  private static final SecureRandom RANDOM = new SecureRandom();

  private final SessionID sessionId;
  private final String username;
  private final byte[] usernameBytes;
  private final PasswordHash passwordHash;
  private final String clientId;

  /**
   * Creates a counterparty from plaintext credentials without retaining the plaintext password.
   *
   * @param sessionId provisioned short acceptor-side SessionID
   * @param username expected Logon Username(553)
   * @param password expected Logon Password(554)
   * @param clientId owning Client
   * @throws IllegalArgumentException when identity, credentials, or Client reference is invalid
   */
  public FixCounterparty(
      String sessionId, String username, String password, String clientId) {
    this(
        parseCanonicalSession(sessionId),
        requireValue(username),
        PasswordHash.hash(requireValue(password)),
        requireValue(clientId));
  }

  private FixCounterparty(
      SessionID sessionId, String username, PasswordHash passwordHash, String clientId) {
    this.sessionId = sessionId;
    this.username = username;
    this.usernameBytes = username.getBytes(StandardCharsets.UTF_8);
    this.passwordHash = Objects.requireNonNull(passwordHash, "passwordHash");
    this.clientId = clientId;
  }

  static FixCounterparty fromStoredHash(
      String sessionId, String username, PasswordHash passwordHash, String clientId) {
    return new FixCounterparty(
        parseCanonicalSession(sessionId),
        requireValue(username),
        passwordHash,
        requireValue(clientId));
  }

  SessionID sessionId() {
    return sessionId;
  }

  String brokerCode() {
    return sessionId.getTargetCompID().substring(1, 5);
  }

  String username() {
    return username;
  }

  byte[] passwordSalt() {
    return passwordHash.salt();
  }

  byte[] passwordDigest() {
    return passwordHash.digest();
  }

  boolean authenticates(String suppliedUsername, String suppliedPassword) {
    final boolean passwordMatch = passwordHash.matches(suppliedPassword);
    final boolean usernameMatch =
        suppliedUsername != null
            && MessageDigest.isEqual(
                usernameBytes, suppliedUsername.getBytes(StandardCharsets.UTF_8));
    return passwordMatch && usernameMatch;
  }

  String clientId() {
    return clientId;
  }

  /** Returns a diagnostic summary without exposing credentials or authorized account IDs. */
  @Override
  public String toString() {
    return "FixCounterparty[credentials=<redacted>]";
  }

  private static SessionID parseCanonicalSession(String rawSessionId) {
    final SessionID parsed = new SessionID(requireValue(rawSessionId));
    FixSessionIdentity.requireAcceptorSession(parsed);
    if (!parsed.toString().equals(rawSessionId)) {
      throw new IllegalArgumentException(
          "FIX counterparty requires a complete canonical SessionID");
    }
    return parsed;
  }

  private static String requireValue(String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException("FIX counterparty identity and credentials are required");
    }
    return value;
  }

  /** Immutable Argon2id salt and digest pair stored for one FIX counterparty. */
  static final class PasswordHash {
    private final byte[] salt;
    private final byte[] digest;

    private PasswordHash(byte[] salt, byte[] digest) {
      this.salt = salt.clone();
      this.digest = digest.clone();
    }

    static PasswordHash hash(String plaintextPassword) {
      final byte[] salt = new byte[SALT_BYTES];
      RANDOM.nextBytes(salt);
      return new PasswordHash(salt, hashArgon2id(plaintextPassword, salt));
    }

    static PasswordHash of(byte[] salt, byte[] digest) {
      if (salt == null || salt.length != SALT_BYTES
          || digest == null || digest.length != HASH_BYTES) {
        throw new IllegalArgumentException("Stored FIX counterparty hash has invalid length");
      }
      return new PasswordHash(salt, digest);
    }

    byte[] salt() {
      return salt.clone();
    }

    byte[] digest() {
      return digest.clone();
    }

    boolean matches(String suppliedPassword) {
      return suppliedPassword != null
          && MessageDigest.isEqual(digest, hashArgon2id(suppliedPassword, salt));
    }

    private static byte[] hashArgon2id(String value, byte[] salt) {
      final byte[] passwordBytes = value.getBytes(StandardCharsets.UTF_8);
      try {
        final Argon2Parameters parameters =
            new Argon2Parameters.Builder(Argon2Parameters.ARGON2_id)
                .withVersion(Argon2Parameters.ARGON2_VERSION_13)
                .withMemoryAsKB(ARGON2_MEMORY_KB)
                .withIterations(ARGON2_ITERATIONS)
                .withParallelism(ARGON2_PARALLELISM)
                .withSalt(salt)
                .build();
        final Argon2BytesGenerator generator = new Argon2BytesGenerator();
        generator.init(parameters);
        final byte[] digest = new byte[HASH_BYTES];
        generator.generateBytes(passwordBytes, digest, 0, digest.length);
        return digest;
      } finally {
        Arrays.fill(passwordBytes, (byte) 0);
      }
    }
  }
}
