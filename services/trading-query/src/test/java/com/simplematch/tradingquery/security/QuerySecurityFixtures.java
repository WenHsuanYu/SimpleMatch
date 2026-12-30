package com.simplematch.tradingquery.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Generates private synthetic credentials and seeds the durable Query security store. */
final class QuerySecurityFixtures {
  private static final SecureRandom RANDOM = new SecureRandom();
  private final UUID accountX;
  private final UUID accountY;
  private final Map<String, JdbcQuerySecurityStore.PrincipalCommand> principals =
      new LinkedHashMap<>();
  private final Map<String, JdbcQuerySecurityStore.CredentialCommand> credentials =
      new LinkedHashMap<>();
  private final Map<String, String> tokens = new LinkedHashMap<>();

  QuerySecurityFixtures() {
    this.accountX = UUID.randomUUID();
    this.accountY = UUID.randomUUID();
    final String[] aliases = {"client-a", "client-b", "client-c", "operations", "client-d"};
    for (int i = 0; i < aliases.length; i++) {
      final String alias = aliases[i];
      final String id = UUID.randomUUID().toString();
      final Set<UUID> grants =
          switch (i) {
            case 0 -> Set.of(accountX);
            case 1 -> Set.of(accountY);
            case 2 -> Set.of(accountX, accountY);
            default -> Set.of();
          };
      principals.put(
          alias,
          new JdbcQuerySecurityStore.PrincipalCommand(
              id, QueryPrincipalStatus.ACTIVE, i == 3, grants));
      addCredential(alias, id, true, Instant.now().plusSeconds(3600));
    }
  }

  String accountX() {
    return accountX.toString();
  }

  String accountY() {
    return accountY.toString();
  }

  String principalId(String alias) {
    return principals.get(alias).principalId();
  }

  String token(String alias) {
    return tokens.get(alias);
  }

  static String sha256Hex(String token) {
    return HexFormat.of().formatHex(sha256(token));
  }

  static byte[] sha256(String token) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.US_ASCII));
    } catch (NoSuchAlgorithmException failure) {
      throw new IllegalStateException("The test JVM does not support SHA-256", failure);
    }
  }

  QuerySecurityFixtures status(String alias, QueryPrincipalStatus status) {
    final var current = principals.get(alias);
    final Set<UUID> grants =
        status == QueryPrincipalStatus.ACTIVE ? current.accountGrants() : Set.of();
    principals.put(
        alias,
        new JdbcQuerySecurityStore.PrincipalCommand(
            current.principalId(), status, current.operationsRead(), grants));
    return this;
  }

  QuerySecurityFixtures credential(
      String alias, String principalAlias, boolean enabled, Instant expiry) {
    addCredential(alias, principals.get(principalAlias).principalId(), enabled, expiry);
    return this;
  }

  void seed(JdbcQuerySecurityStore store) {
    for (var principal : principals.values()) {
      store.upsertPrincipal(principal, 1000L);
    }
    for (var credential : credentials.values()) {
      store.upsertCredential(credential);
    }
  }

  private void addCredential(
      String alias, String principalId, boolean enabled, Instant expiry) {
    final byte[] random = new byte[32];
    RANDOM.nextBytes(random);
    final String token = Base64.getUrlEncoder().withoutPadding().encodeToString(random);
    tokens.put(alias, token);
    credentials.put(
        alias,
        new JdbcQuerySecurityStore.CredentialCommand(
            UUID.randomUUID().toString(), principalId, sha256Hex(token), enabled, expiry));
  }
}
