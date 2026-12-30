package com.simplematch.tradingquery.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.Base64;
import java.util.Optional;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.springframework.dao.DataAccessException;
import org.springframework.security.authentication.AuthenticationServiceException;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.transaction.TransactionException;

/** Verifies provisioned opaque Bearer tokens directly against durable Query security records. */
public final class QuerySecurityPolicy {
  private static final Pattern TOKEN = Pattern.compile("[A-Za-z0-9_-]{43}");
  private final Function<byte[], Optional<JdbcQuerySecurityStore.StoredCredential>> lookup;
  private final Clock clock;

  /** Creates a DB-backed policy evaluated live per request. */
  public QuerySecurityPolicy(JdbcQuerySecurityStore store, Clock clock) {
    this(store::findByTokenSha256, clock);
  }

  QuerySecurityPolicy(
      Function<byte[], Optional<JdbcQuerySecurityStore.StoredCredential>> lookup, Clock clock) {
    this.lookup = lookup;
    this.clock = clock;
  }

  /**
   * Establishes identity only from a canonical opaque credential; never from account selectors.
   *
   * @param token the externally provisioned HTTP Bearer value, never an operator or FIX secret
   * @return the registered active principal and its coherent account/operations entitlements
   * @throws BadCredentialsException if the credential is invalid, expired, disabled, or inactive
   * @throws AuthenticationServiceException if the backing security store is unavailable
   */
  public QueryPrincipal authenticate(String token) {
    requireCanonicalToken(token);
    final byte[] digest = digest(token);
    final JdbcQuerySecurityStore.StoredCredential stored;
    try {
      stored = lookup.apply(digest).orElseThrow(QuerySecurityPolicy::invalidCredential);
    } catch (DataAccessException | TransactionException failure) {
      throw new AuthenticationServiceException("Query security store is unavailable", failure);
    }
    final JdbcQuerySecurityStore.PrincipalRecord principal = stored.principal();
    if (!stored.matchesDigest(digest)
        || !stored.enabled()
        || principal.status() != QueryPrincipalStatus.ACTIVE
        || !clock.instant().isBefore(stored.expiresAt())) {
      throw invalidCredential();
    }
    return new QueryPrincipal(
        principal.principalId(),
        principal.policyVersion(),
        principal.accountGrants(),
        principal.operationsRead());
  }

  private void requireCanonicalToken(String token) {
    if (token == null || !TOKEN.matcher(token).matches()) {
      throw invalidCredential();
    }
    final byte[] decoded = Base64.getUrlDecoder().decode(token);
    if (decoded.length != 32
        || !Base64.getUrlEncoder().withoutPadding().encodeToString(decoded).equals(token)) {
      throw invalidCredential();
    }
  }

  private byte[] digest(String token) {
    try {
      return MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.US_ASCII));
    } catch (NoSuchAlgorithmException failure) {
      throw new IllegalStateException("The Query JVM does not support SHA-256", failure);
    }
  }

  private static BadCredentialsException invalidCredential() {
    return new BadCredentialsException("Query credential is invalid");
  }
}
