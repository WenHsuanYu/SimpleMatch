package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** Public, post-Flyway entry point for exact Risk/Account CDC publication provisioning. */
public final class PostgresPublications {
  static final List<Outbox> OUTBOXES = List.of(
      new Outbox("risk_service", "risk_service_migrator", Principal.RISK_CDC,
          "dbz_risk_service_outbox", "risk_service_outbox"),
      new Outbox("account_service", "account_service_migrator", Principal.ACCOUNT_CDC,
          "dbz_account_service_outbox", "account_service_outbox"));

  private PostgresPublications() {}

  /**
   * Atomically creates two insert-only publications and their CDC SELECT grants.
   *
   * <p>Only an attested, run-owned database can be changed. Exact reentry is
   * idempotent; partial or drifted state fails without changing existing
   * replication slots or other publication identities. Discard the administrator connection
   * after any rollback or auto-commit restoration failure; its transaction state is uncertain.
   *
   * @param administrator superuser connection to the attested disposable database
   * @param ownership independently recorded run and server identity
   * @throws SQLException if PostgreSQL rejects a catalog operation
   */
  public static void provision(Connection administrator, RunOwnership ownership)
      throws SQLException {
    PublicationPhase.run(administrator, ownership, true);
  }

  /**
   * Verifies the complete critical publication and CDC authorization gate without creating it.
   * Discard the administrator connection after any rollback or auto-commit restoration failure.
   *
   * @param administrator superuser connection to the attested disposable database
   * @param ownership independently recorded run and server identity
   * @throws SQLException if PostgreSQL rejects a catalog operation
   */
  public static void verify(Connection administrator, RunOwnership ownership)
      throws SQLException {
    PublicationPhase.run(administrator, ownership, false);
  }

  /**
   * Gates critical connector startup on precreated publications and real CDC authentication.
   *
   * <p>This operation never creates publications, alters grants, or creates/resets
   * replication slots. Call before starting Connect or registering either connector;
   * a failed proof must stop startup without fallback to privileged credentials.
   *
   * @param administrator attested run-owned administrator connection
   * @param ownership independently recorded run and server identity
   * @param riskCdc authenticated Risk connector JDBC session
   * @param accountCdc authenticated Account connector JDBC session
   * @throws SQLException if a database operation fails
   */
  public static void verifyConnectorReadiness(Connection administrator, RunOwnership ownership,
      Connection riskCdc, Connection accountCdc) throws SQLException {
    verify(administrator, ownership);
    PublicationAuthenticatedSessions.verify(riskCdc, Principal.RISK_CDC, ownership);
    PublicationAuthenticatedSessions.verify(accountCdc, Principal.ACCOUNT_CDC, ownership);
  }

  /**
   * Returns read-only catalog proof of both exact publications to restricted Flyway migrators.
   *
   * <p>This narrow positive condition permits the T02 verifier to recognize
   * Risk or Account CDC SELECT on its own Outbox during subsequent migration
   * reentry; it never grants permissions or substitutes for the full startup gate.
   *
   * @param reader a verified database session with catalog visibility
   * @return whether both original insert-only publications have exact definitions
   * @throws SQLException if a catalog query fails
   */
  public static boolean hasExactCriticalPublications(Connection reader) throws SQLException {
    return PublicationCatalog.hasExactCriticalPublications(reader);
  }

  /** Fixed trusted publication names, owning migrators, replication logins and slot identities. */
  record Outbox(String schema, String migrator, Principal cdc, String publication, String slot) {}
}
