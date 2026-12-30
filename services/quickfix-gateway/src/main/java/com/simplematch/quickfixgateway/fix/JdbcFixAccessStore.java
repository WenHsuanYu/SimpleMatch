package com.simplematch.quickfixgateway.fix;

import java.sql.Array;
import java.sql.SQLException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;

/** PostgreSQL-backed deep module owning FIX business Clients, broker/account ownership, and sessions. */
public class JdbcFixAccessStore {
  private final JdbcClient jdbc;

  /** Creates a JDBC store bound to the Gateway DataSource. */
  public JdbcFixAccessStore(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  /** Loads all active FIX Clients and enabled counterparties into an immutable snapshot. */
  @Transactional(readOnly = true)
  public AccessSnapshot loadActiveSnapshot() {
    final List<FixClient> clients =
        jdbc.sql(
                """
                SELECT c.client_id,
                       COALESCE(
                         (SELECT array_agg(b.broker_code ORDER BY b.broker_code)
                          FROM quickfix_gateway.fix_client_brokers b
                          WHERE b.client_id = c.client_id),
                         ARRAY[]::varchar[]
                       ) AS broker_codes,
                       COALESCE(
                         (SELECT array_agg(a.account_id::text ORDER BY a.account_id)
                          FROM quickfix_gateway.fix_client_accounts a
                          WHERE a.client_id = c.client_id),
                         ARRAY[]::text[]
                       ) AS account_ids
                FROM quickfix_gateway.fix_clients c
                WHERE c.status = 'ACTIVE'
                ORDER BY c.client_id
                """)
            .query(
                (rs, rowNum) ->
                    new FixClient(
                        rs.getString("client_id"),
                        readStringArray(rs.getArray("broker_codes")),
                        readStringArray(rs.getArray("account_ids"))))
            .list();
    final List<FixCounterparty> counterparties =
        jdbc.sql(
                """
                SELECT p.session_id, p.username, p.password_salt, p.password_hash, p.client_id
                FROM quickfix_gateway.fix_counterparties p
                JOIN quickfix_gateway.fix_clients c ON c.client_id = p.client_id
                WHERE p.enabled = TRUE AND c.status = 'ACTIVE'
                ORDER BY p.session_id
                """)
            .query(
                (rs, rowNum) ->
                    FixCounterparty.fromStoredHash(
                        rs.getString("session_id"),
                        rs.getString("username"),
                        FixCounterparty.PasswordHash.of(
                            rs.getBytes("password_salt"), rs.getBytes("password_hash")),
                        rs.getString("client_id")))
            .list();
    return new AccessSnapshot(counterparties, clients);
  }

  /** Atomically upserts a FIX Client and replaces its broker codes and owned accounts. */
  @Transactional
  public void upsertClient(FixClient client, boolean active, long updatedAtUnixMs) {
    jdbc.sql(
            """
            INSERT INTO quickfix_gateway.fix_clients (client_id, status, updated_at_unix_ms)
            VALUES (:clientId, :status, :updatedAt)
            ON CONFLICT (client_id) DO UPDATE
              SET status = EXCLUDED.status,
                  updated_at_unix_ms = EXCLUDED.updated_at_unix_ms
            """)
        .param("clientId", client.clientId())
        .param("status", active ? "ACTIVE" : "DISABLED")
        .param("updatedAt", updatedAtUnixMs)
        .update();
    if (active) {
      final List<String> orphanedSessions =
          jdbc.sql(
                  """
                  SELECT session_id
                  FROM quickfix_gateway.fix_counterparties
                  WHERE client_id = :clientId AND enabled = TRUE
                  """)
              .param("clientId", client.clientId())
              .query(String.class)
              .list()
              .stream()
              .filter(
                  sessionId -> {
                    final int arrow = sessionId.indexOf("->");
                    final String broker =
                        arrow > 0 && sessionId.length() >= arrow + 7
                            ? sessionId.substring(arrow + 3, arrow + 7)
                            : "";
                    return !client.brokerCodes().contains(broker);
                  })
              .toList();
      if (!orphanedSessions.isEmpty()) {
        throw new OwnershipConflictException(
            "Cannot remove broker code still referenced by enabled FIX session(s): "
                + orphanedSessions);
      }
    }
    jdbc.sql("DELETE FROM quickfix_gateway.fix_client_brokers WHERE client_id = :clientId")
        .param("clientId", client.clientId())
        .update();
    jdbc.sql("DELETE FROM quickfix_gateway.fix_client_accounts WHERE client_id = :clientId")
        .param("clientId", client.clientId())
        .update();
    try {
      jdbc.sql(
              """
              INSERT INTO quickfix_gateway.fix_client_brokers (broker_code, client_id)
              SELECT unnest(:brokers::varchar[]), :clientId
              """)
          .param("brokers", client.brokerCodes().toArray(String[]::new))
          .param("clientId", client.clientId())
          .update();
      jdbc.sql(
              """
              INSERT INTO quickfix_gateway.fix_client_accounts (account_id, client_id)
              SELECT unnest(:accounts::uuid[]), :clientId
              """)
          .param(
              "accounts",
              client.accountIds().stream().map(UUID::fromString).toArray(UUID[]::new))
          .param("clientId", client.clientId())
          .update();
    } catch (DataIntegrityViolationException conflict) {
      if ("23505".equals(sqlStateOf(conflict))) {
        throw new OwnershipConflictException(
            "Broker code or account is already owned by another FIX Client");
      }
      throw conflict;
    }
  }

  /** Atomically upserts a FIX counterparty session with its Argon2id password hash. */
  @Transactional
  public void upsertCounterparty(
      FixCounterparty counterparty, boolean enabled, long updatedAtUnixMs) {
    final boolean clientExists =
        jdbc.sql(
                """
                SELECT EXISTS(
                  SELECT 1 FROM quickfix_gateway.fix_clients WHERE client_id = :clientId
                )
                """)
            .param("clientId", counterparty.clientId())
            .query(Boolean.class)
            .single();
    if (!clientExists) {
      throw new UnknownClientException(counterparty.clientId());
    }
    final boolean brokerOwned =
        jdbc.sql(
                """
                SELECT EXISTS(
                  SELECT 1 FROM quickfix_gateway.fix_client_brokers
                  WHERE client_id = :clientId AND broker_code = :brokerCode
                )
                """)
            .param("clientId", counterparty.clientId())
            .param("brokerCode", counterparty.brokerCode())
            .query(Boolean.class)
            .single();
    if (!brokerOwned) {
      throw new OwnershipConflictException(
          "FIX Client does not own broker code for session: " + counterparty.brokerCode());
    }
    jdbc.sql(
            """
            INSERT INTO quickfix_gateway.fix_counterparties
              (session_id, client_id, username, password_salt, password_hash, enabled,
               updated_at_unix_ms)
            VALUES (:sessionId, :clientId, :username, :salt, :hash, :enabled, :updatedAt)
            ON CONFLICT (session_id) DO UPDATE
              SET client_id = EXCLUDED.client_id,
                  username = EXCLUDED.username,
                  password_salt = EXCLUDED.password_salt,
                  password_hash = EXCLUDED.password_hash,
                  enabled = EXCLUDED.enabled,
                  updated_at_unix_ms = EXCLUDED.updated_at_unix_ms
            """)
        .param("sessionId", counterparty.sessionId().toString())
        .param("clientId", counterparty.clientId())
        .param("username", counterparty.username())
        .param("salt", counterparty.passwordSalt())
        .param("hash", counterparty.passwordDigest())
        .param("enabled", enabled)
        .param("updatedAt", updatedAtUnixMs)
        .update();
  }

  private static Set<String> readStringArray(Array sqlArray) throws SQLException {
    final Set<String> values = new LinkedHashSet<>();
    if (sqlArray != null) {
      for (Object item : (Object[]) sqlArray.getArray()) {
        values.add(String.valueOf(item));
      }
    }
    return Set.copyOf(values);
  }

  private static String sqlStateOf(Throwable failure) {
    for (Throwable cur = failure; cur != null; cur = cur.getCause()) {
      if (cur instanceof SQLException sql && sql.getSQLState() != null) {
        return sql.getSQLState();
      }
    }
    return "";
  }

  /** Immutable snapshot of active FIX Clients and enabled counterparties. */
  public record AccessSnapshot(List<FixCounterparty> counterparties, List<FixClient> clients) {
    /** Copies both collections defensively. */
    public AccessSnapshot {
      counterparties = List.copyOf(counterparties);
      clients = List.copyOf(clients);
    }
  }

  /** Raised when a FIX counterparty references an unregistered Client. */
  public static final class UnknownClientException extends RuntimeException {
    UnknownClientException(String clientId) {
      super("Unknown FIX Client: " + clientId);
    }
  }

  /** Raised when a broker code or account conflicts with existing Client ownership. */
  public static final class OwnershipConflictException extends RuntimeException {
    OwnershipConflictException(String message) {
      super(message);
    }
  }
}
