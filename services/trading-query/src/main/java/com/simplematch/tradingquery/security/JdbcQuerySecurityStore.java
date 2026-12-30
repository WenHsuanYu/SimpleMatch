package com.simplematch.tradingquery.security;

import java.security.MessageDigest;
import java.sql.SQLException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;

/** PostgreSQL-backed deep module owning Trading Query principals, grants, and verifiers. */
public class JdbcQuerySecurityStore {
  private final JdbcClient jdbc;

  /** Creates a JDBC security store bound to the Query DataSource. */
  public JdbcQuerySecurityStore(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** Looks up a credential and its owning principal/grants atomically in one SQL query. */
  public Optional<StoredCredential> findByTokenSha256(byte[] tokenSha256) {
    return jdbc.sql(
            """
            SELECT c.token_sha256, c.enabled, c.expires_at_unix_ms,
                   p.principal_id, p.status, p.policy_version, p.operations_read,
                   COALESCE(
                     array_agg(g.account_id ORDER BY g.account_id)
                       FILTER (WHERE g.account_id IS NOT NULL),
                     ARRAY[]::uuid[]
                   ) AS account_grants
            FROM query_service.query_credentials c
            JOIN query_service.query_principals p ON p.principal_id = c.principal_id
            LEFT JOIN query_service.query_principal_account_grants g
              ON g.principal_id = p.principal_id AND p.status = 'ACTIVE'
            WHERE c.token_sha256 = :sha256
            GROUP BY c.credential_id, p.principal_id
            """)
        .param("sha256", tokenSha256)
        .query(
            (rs, rowNum) -> {
              final var sqlArray = rs.getArray("account_grants");
              final Set<UUID> grants = new LinkedHashSet<>();
              if (sqlArray != null) {
                for (Object item : (Object[]) sqlArray.getArray()) {
                  grants.add((UUID) item);
                }
              }
              return new StoredCredential(
                  rs.getBytes("token_sha256"),
                  rs.getBoolean("enabled"),
                  Instant.ofEpochMilli(rs.getLong("expires_at_unix_ms")),
                  new PrincipalRecord(
                      rs.getString("principal_id"),
                      QueryPrincipalStatus.valueOf(rs.getString("status")),
                      rs.getBoolean("operations_read"),
                      Set.copyOf(grants),
                      rs.getLong("policy_version")));
            })
        .optional();
  }

  /** Upserts a validated principal and atomically replaces its account grants. */
  @Transactional
  public PrincipalRecord upsertPrincipal(PrincipalCommand command, long updatedAtUnixMs) {
    final long policyVersion =
        jdbc.sql(
                """
                INSERT INTO query_service.query_principals
                  (principal_id, status, operations_read, policy_version, updated_at_unix_ms)
                VALUES (:principalId, :status, :operationsRead, 1, :updatedAt)
                ON CONFLICT (principal_id) DO UPDATE
                  SET status = EXCLUDED.status,
                      operations_read = EXCLUDED.operations_read,
                      policy_version = query_service.query_principals.policy_version + 1,
                      updated_at_unix_ms = EXCLUDED.updated_at_unix_ms
                RETURNING policy_version
                """)
            .param("principalId", command.principalId())
            .param("status", command.status().name())
            .param("operationsRead", command.operationsRead())
            .param("updatedAt", updatedAtUnixMs)
            .query(Long.class)
            .single();
    jdbc.sql("DELETE FROM query_service.query_principal_account_grants WHERE principal_id = :id")
        .param("id", command.principalId())
        .update();
    if (!command.accountGrants().isEmpty()) {
      jdbc.sql(
              """
              INSERT INTO query_service.query_principal_account_grants (principal_id, account_id)
              SELECT :principalId, unnest(:grants::uuid[])
              """)
          .param("principalId", command.principalId())
          .param("grants", command.accountGrants().toArray(UUID[]::new))
          .update();
    }
    return new PrincipalRecord(
        command.principalId(),
        command.status(),
        command.operationsRead(),
        command.accountGrants(),
        policyVersion);
  }

  /** Upserts a validated credential verifier bound to an existing principal. */
  @Transactional
  public CredentialRecord upsertCredential(CredentialCommand command) {
    try {
      jdbc.sql(
              """
              INSERT INTO query_service.query_credentials
                (credential_id, principal_id, token_sha256, enabled, expires_at_unix_ms)
              VALUES (:credentialId, :principalId, :sha256, :enabled, :expiresAt)
              ON CONFLICT (credential_id) DO UPDATE
                SET principal_id = EXCLUDED.principal_id,
                    token_sha256 = EXCLUDED.token_sha256,
                    enabled = EXCLUDED.enabled,
                    expires_at_unix_ms = EXCLUDED.expires_at_unix_ms
              """)
          .param("credentialId", command.credentialId())
          .param("principalId", command.principalId())
          .param("sha256", command.sha256Bytes())
          .param("enabled", command.enabled())
          .param("expiresAt", command.expiresAt().toEpochMilli())
          .update();
    } catch (DataIntegrityViolationException violation) {
      if ("23503".equals(sqlStateOf(violation))) {
        throw new UnknownPrincipalException(command.principalId());
      }
      throw new DuplicateVerifierException();
    }
    return new CredentialRecord(
        command.credentialId(), command.principalId(), command.enabled(), command.expiresAt());
  }

  private static String sqlStateOf(Throwable failure) {
    for (Throwable cur = failure; cur != null; cur = cur.getCause()) {
      if (cur instanceof SQLException sql && sql.getSQLState() != null) {
        return sql.getSQLState();
      }
    }
    return "";
  }

  private static String requireIdentity(String identity) {
    if (identity == null
        || identity.isBlank()
        || identity
            .codePoints()
            .anyMatch(value -> Character.isWhitespace(value) || Character.isISOControl(value))) {
      throw new IllegalArgumentException(
          "Query identity must not be empty or contain whitespace or control characters");
    }
    return identity;
  }

  /** Validated Value Object for upserting a Query principal and its account grants. */
  public record PrincipalCommand(
      String principalId,
      QueryPrincipalStatus status,
      boolean operationsRead,
      Set<UUID> accountGrants) {
    /** Enforces identity, status, and non-ACTIVE grant invariants at the boundary. */
    public PrincipalCommand {
      requireIdentity(principalId);
      if (status == null) {
        throw new IllegalArgumentException("Query principal status is required");
      }
      accountGrants = accountGrants == null ? Set.of() : Set.copyOf(accountGrants);
      if (status != QueryPrincipalStatus.ACTIVE && !accountGrants.isEmpty()) {
        throw new IllegalArgumentException(
            "Only an ACTIVE Query principal can have account grants");
      }
    }

    /** Parses and validates canonical UUID strings at the HTTP boundary. */
    public static PrincipalCommand fromRaw(
        String principalId, String rawStatus, boolean operationsRead, List<String> rawGrants) {
      if (rawStatus == null) {
        throw new IllegalArgumentException("Query principal status is required");
      }
      final QueryPrincipalStatus parsedStatus = QueryPrincipalStatus.valueOf(rawStatus);
      final Set<UUID> parsedGrants = new LinkedHashSet<>();
      if (rawGrants != null) {
        for (String entry : rawGrants) {
          if (entry == null) {
            throw new IllegalArgumentException("Null account grant");
          }
          final UUID uuid = UUID.fromString(entry);
          if (!uuid.toString().equals(entry) || !parsedGrants.add(uuid)) {
            throw new IllegalArgumentException("Account grants must be unique canonical UUIDs");
          }
        }
      }
      return new PrincipalCommand(
          principalId, parsedStatus, operationsRead, Set.copyOf(parsedGrants));
    }
  }

  /** Validated Value Object for upserting a Query credential verifier. */
  public record CredentialCommand(
      String credentialId,
      String principalId,
      String sha256Hex,
      boolean enabled,
      Instant expiresAt) {
    /** Enforces canonical identity, 64-char lowercase hex SHA-256, and non-negative expiry. */
    public CredentialCommand {
      requireIdentity(credentialId);
      requireIdentity(principalId);
      if (sha256Hex == null || !sha256Hex.matches("[0-9a-f]{64}")) {
        throw new IllegalArgumentException("Query credential requires a 64-char hex SHA-256");
      }
      if (expiresAt == null || expiresAt.toEpochMilli() < 0) {
        throw new IllegalArgumentException("Query credential requires a non-negative expiry");
      }
    }

    byte[] sha256Bytes() {
      return HexFormat.of().parseHex(sha256Hex);
    }
  }

  /** Stored credential joined with its owning principal record. */
  public static final class StoredCredential {
    private final byte[] tokenSha256;
    private final boolean enabled;
    private final Instant expiresAt;
    private final PrincipalRecord principal;

    /** Creates an immutable stored credential snapshot without exposing raw verifier bytes. */
    public StoredCredential(
        byte[] tokenSha256, boolean enabled, Instant expiresAt, PrincipalRecord principal) {
      this.tokenSha256 = tokenSha256.clone();
      this.enabled = enabled;
      this.expiresAt = expiresAt;
      this.principal = principal;
    }

    /** Compares the candidate SHA-256 digest in constant time. */
    public boolean matchesDigest(byte[] candidate) {
      return MessageDigest.isEqual(tokenSha256, candidate);
    }

    /** Returns whether this credential is currently enabled. */
    public boolean enabled() {
      return enabled;
    }

    /** Returns the exclusive expiry instant of this credential. */
    public Instant expiresAt() {
      return expiresAt;
    }

    /** Returns the owning principal record. */
    public PrincipalRecord principal() {
      return principal;
    }
  }

  /** Persisted principal state returned after administrative mutation. */
  public record PrincipalRecord(
      String principalId,
      QueryPrincipalStatus status,
      boolean operationsRead,
      Set<UUID> accountGrants,
      long policyVersion) {
    /** Copies grants defensively. */
    public PrincipalRecord {
      accountGrants = Set.copyOf(accountGrants);
    }
  }

  /** Persisted credential metadata returned after administrative mutation (never exposes digest). */
  public record CredentialRecord(
      String credentialId, String principalId, boolean enabled, Instant expiresAt) {}

  /** Raised when a credential references an unregistered principal. */
  public static final class UnknownPrincipalException extends RuntimeException {
    UnknownPrincipalException(String principalId) {
      super("Unknown Query principal: " + principalId);
    }
  }

  /** Raised when a SHA-256 verifier is already registered under a different credential ID. */
  public static final class DuplicateVerifierException extends RuntimeException {
    DuplicateVerifierException() {
      super("Query credential verifier is already registered");
    }
  }
}
