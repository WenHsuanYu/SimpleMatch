package com.simplematch.tradingquery.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.security.authentication.AuthenticationServiceException;
import org.springframework.security.authentication.BadCredentialsException;

class QuerySecurityPolicyTest {
  @Test
  void boundedCredentialOverlapPreservesPrincipalAndExpiresAtExactBoundary() {
    final Instant now = Instant.parse("2026-08-27T01:00:00Z");
    final var fixtures =
        new QuerySecurityFixtures().credential("replacement", "operations", true, now.plusSeconds(3600));
    final var principal =
        new JdbcQuerySecurityStore.PrincipalRecord(
            fixtures.principalId("operations"), QueryPrincipalStatus.ACTIVE, true, Set.of(), 1L);
    final var stored =
        Map.of(
            QuerySecurityFixtures.sha256Hex(fixtures.token("operations")),
            new JdbcQuerySecurityStore.StoredCredential(
                QuerySecurityFixtures.sha256(fixtures.token("operations")),
                true,
                now.plusSeconds(60),
                principal),
            QuerySecurityFixtures.sha256Hex(fixtures.token("replacement")),
            new JdbcQuerySecurityStore.StoredCredential(
                QuerySecurityFixtures.sha256(fixtures.token("replacement")),
                true,
                now.plusSeconds(3600),
                principal));
    final var before =
        new QuerySecurityPolicy(
            digest -> Optional.ofNullable(stored.get(HexFormat.of().formatHex(digest))),
            Clock.fixed(now, ZoneOffset.UTC));
    final var atExpiry =
        new QuerySecurityPolicy(
            digest -> Optional.ofNullable(stored.get(HexFormat.of().formatHex(digest))),
            Clock.fixed(now.plusSeconds(60), ZoneOffset.UTC));

    assertThat(before.authenticate(fixtures.token("operations")).id())
        .isEqualTo(before.authenticate(fixtures.token("replacement")).id());
    assertThatThrownBy(() -> atExpiry.authenticate(fixtures.token("operations")))
        .isInstanceOf(BadCredentialsException.class);
    assertThat(atExpiry.authenticate(fixtures.token("replacement")).id())
        .isEqualTo(principal.principalId());
  }

  @Test
  void retiredPrincipalCannotAuthenticateWithStillValidCredential() {
    final var fixtures = new QuerySecurityFixtures();
    final String token = fixtures.token("client-d");
    final var retired =
        new JdbcQuerySecurityStore.StoredCredential(
            QuerySecurityFixtures.sha256(token),
            true,
            Instant.now().plusSeconds(3600),
            new JdbcQuerySecurityStore.PrincipalRecord(
                fixtures.principalId("client-d"),
                QueryPrincipalStatus.RETIRED,
                false,
                Set.of(),
                1L));
    final var policy = new QuerySecurityPolicy(digest -> Optional.of(retired), Clock.systemUTC());

    assertThatThrownBy(() -> policy.authenticate(token))
        .isInstanceOf(BadCredentialsException.class);
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {"malformed", "Bearer untrusted"})
  void invalidTokensAreRejectedBeforeQueryingStore(String token) {
    final var policy =
        new QuerySecurityPolicy(
            digest -> {
              throw new AssertionError("Malformed token must not hit store");
            },
            Clock.systemUTC());
    assertThatThrownBy(() -> policy.authenticate(token))
        .isInstanceOf(BadCredentialsException.class);
  }

  @Test
  void databaseOutageThrowsAuthenticationServiceExceptionInsteadOfBadCredentials() {
    final var fixtures = new QuerySecurityFixtures();
    final var policy =
        new QuerySecurityPolicy(
            digest -> {
              throw new DataAccessResourceFailureException("db down");
            },
            Clock.systemUTC());
    assertThatThrownBy(() -> policy.authenticate(fixtures.token("operations")))
        .isInstanceOf(AuthenticationServiceException.class);
  }
}
