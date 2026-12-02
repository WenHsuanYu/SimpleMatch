package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import com.simplematch.tools.postgresql.PostgresPublications.Outbox;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/** Read-only checks for the run marker, Outbox ownership, publication catalog and slot identity. */
final class PublicationCatalog {
  private PublicationCatalog() {}

  static void verifyEnvironment(Connection admin, RunOwnership ownership) throws SQLException {
    BootstrapExecutor.checkOwnedCluster(admin, ownership);
    verifyRunMarker(admin, ownership);
    for (var outbox : PostgresPublications.OUTBOXES) {
      verifyOutboxTable(admin, outbox);
      verifySlotIfPresent(admin, ownership, outbox);
    }
  }

  static boolean hasExactCriticalPublications(Connection reader) throws SQLException {
    Objects.requireNonNull(reader);
    if (BootstrapSql.count(reader, "SELECT count(*) FROM pg_publication")
        != PostgresPublications.OUTBOXES.size()
        || BootstrapSql.count(reader, "SELECT count(*) FROM pg_publication_rel")
            != PostgresPublications.OUTBOXES.size()
        || BootstrapSql.count(reader, "SELECT count(*) FROM pg_publication_namespace") != 0) {
      return false;
    }
    for (var outbox : PostgresPublications.OUTBOXES) {
      if (!matchesPublication(reader, outbox)) {
        return false;
      }
    }
    return true;
  }

  static void requireExactPublications(Connection reader) throws SQLException {
    if (!hasExactCriticalPublications(reader)) {
      throw new IllegalStateException("Critical CDC publication definition mismatch");
    }
  }

  private static boolean matchesPublication(Connection reader, Outbox outbox) throws SQLException {
    final String sql = "SELECT count(*) FROM pg_publication p "
        + "JOIN pg_database d ON d.datname=current_database() "
        + "JOIN pg_roles r ON r.oid=p.pubowner AND r.rolsuper "
        + "WHERE p.pubname=? AND p.pubowner=d.datdba "
        + "AND NOT p.puballtables AND p.pubinsert AND NOT p.pubupdate "
        + "AND NOT p.pubdelete AND NOT p.pubtruncate AND NOT p.pubviaroot "
        + "AND (SELECT count(*) FROM pg_publication_rel pr "
        + "WHERE pr.prpubid=p.oid) = 1 "
        + "AND (SELECT count(*) FROM pg_publication_rel pr "
        + "JOIN pg_class c ON c.oid=pr.prrelid "
        + "JOIN pg_namespace n ON n.oid=c.relnamespace "
        + "WHERE pr.prpubid=p.oid AND n.nspname=? AND c.relname='outbox' "
        + "AND pr.prqual IS NULL AND pr.prattrs IS NULL) = 1";
    try (var query = reader.prepareStatement(sql)) {
      query.setString(1, outbox.publication());
      query.setString(2, outbox.schema());
      try (var rows = query.executeQuery()) {
        return rows.next() && rows.getLong(1) == 1;
      }
    }
  }

  private static void verifyRunMarker(Connection admin, RunOwnership ownership)
      throws SQLException {
    final String sql = "SELECT count(*) FROM simplematch_bootstrap.identity "
        + "WHERE run_id=?::uuid AND database_name=? AND system_identifier=?";
    try (var query = admin.prepareStatement(sql)) {
      query.setString(1, ownership.runId().toString());
      query.setString(2, ownership.database());
      query.setString(3, ownership.systemIdentifier());
      try (var rows = query.executeQuery()) {
        if (!rows.next() || rows.getLong(1) != 1
            || BootstrapSql.count(admin, "SELECT count(*) FROM simplematch_bootstrap.identity")
                != 1) {
          throw new IllegalStateException("Publication run identity mismatch");
        }
      }
    }
  }

  private static void verifyOutboxTable(Connection admin, Outbox outbox) throws SQLException {
    final String sql = "SELECT c.relkind, pg_get_userbyid(c.relowner) "
        + "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        + "WHERE n.nspname=? AND c.relname='outbox'";
    try (var query = admin.prepareStatement(sql)) {
      query.setString(1, outbox.schema());
      try (var rows = query.executeQuery()) {
        if (!rows.next() || !"r".equals(rows.getString(1))
            || !outbox.migrator().equals(rows.getString(2)) || rows.next()) {
          throw new IllegalStateException("Critical Outbox owner or relation mismatch");
        }
      }
    }
  }

  private static void verifySlotIfPresent(Connection admin, RunOwnership ownership,
      Outbox outbox) throws SQLException {
    final String query = "SELECT slot_type, plugin, database, temporary "
        + "FROM pg_replication_slots WHERE slot_name=?";
    try (var statement = admin.prepareStatement(query)) {
      statement.setString(1, outbox.slot());
      try (var rows = statement.executeQuery()) {
        if (rows.next() && (!"logical".equals(rows.getString(1))
            || !"pgoutput".equals(rows.getString(2))
            || !ownership.database().equals(rows.getString(3)) || rows.getBoolean(4))) {
          throw new IllegalStateException("Existing critical replication slot mismatch");
        }
      }
    }
  }
}
