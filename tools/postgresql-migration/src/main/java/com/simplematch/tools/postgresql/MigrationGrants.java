package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import com.simplematch.tools.postgresql.PostgresMigration.SequenceGrant;
import com.simplematch.tools.postgresql.PostgresMigration.TableGrant;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;

/** Object-level grants and strict PostgreSQL ACL verification, excluding Flyway metadata. */
final class MigrationGrants {
  private MigrationGrants() {}

  static void verifyDefaults(final Connection migrator) throws SQLException {
    final Set<String> missingOwners = new HashSet<>();
    for (var owner : Owner.values()) {
      missingOwners.add(owner.migratorRole());
    }
    final String query = "SELECT r.rolname, d.defaclnamespace, d.defaclobjtype, "
        + "NOT EXISTS (SELECT 1 FROM aclexplode(d.defaclacl) a "
        + "WHERE a.grantee<>d.defaclrole) "
        + "FROM pg_default_acl d JOIN pg_roles r ON r.oid=d.defaclrole";
    try (var sql = migrator.prepareStatement(query)) {
      try (var rows = sql.executeQuery()) {
        while (rows.next()) {
          verifyDefaultEntry(rows, missingOwners);
        }
      }
    }
    if (!missingOwners.isEmpty()) {
      throw new IllegalStateException("Missing PostgreSQL function default privileges");
    }
  }

  private static void verifyDefaultEntry(final ResultSet rows, final Set<String> missingOwners)
      throws SQLException {
    if (!missingOwners.remove(rows.getString(1)) || rows.getLong(2) != 0
        || !"f".equals(rows.getString(3)) || !rows.getBoolean(4)) {
      throw new IllegalStateException("Unexpected PostgreSQL default privileges");
    }
  }

  static void authorize(final Connection migrator, final Owner owner, final Policy policy)
      throws SQLException {
    if (!migrator.getAutoCommit()) {
      throw new IllegalArgumentException("Owner authorizer requires an auto-commit session");
    }
    migrator.setAutoCommit(false);
    try {
      MigrationCatalogVerifier.verifyCatalog(migrator, owner, policy, false);
      try (var sql = migrator.createStatement()) {
        for (TableGrant table : policy.tables()) {
          sql.execute("GRANT " + privilegeList(table.privileges()) + " ON TABLE "
              + SqlIdentifiers.qualified(owner.schema(), table.name())
              + " TO \"" + owner.runtimeRole() + "\"");
        }
        for (SequenceGrant sequence : policy.sequences()) {
          sql.execute("GRANT " + privilegeList(sequence.privileges()) + " ON SEQUENCE "
              + SqlIdentifiers.qualified(owner.schema(), sequence.name())
              + " TO \"" + owner.runtimeRole() + "\"");
        }
        for (var function : policy.functions()) {
          sql.execute("GRANT EXECUTE ON FUNCTION \"" + owner.schema() + "\"."
              + function.signature() + " TO \"" + owner.runtimeRole() + "\"");
        }
      }
      MigrationCatalogVerifier.verifyCatalog(migrator, owner, policy, true);
      migrator.commit();
    } catch (SQLException | RuntimeException exception) {
      rollbackAndRestore(migrator, exception);
      throw exception;
    }
    migrator.setAutoCommit(true);
  }

  private static void rollbackAndRestore(final Connection migrator, final Exception original) {
    try {
      migrator.rollback();
    } catch (SQLException rollbackFailure) {
      original.addSuppressed(rollbackFailure);
      return;
    }
    try {
      migrator.setAutoCommit(true);
    } catch (SQLException restoreFailure) {
      original.addSuppressed(restoreFailure);
    }
  }

  private static String privilegeList(final Set<? extends Enum<?>> privileges) {
    return privileges.stream().map(Enum::name).sorted()
        .collect(java.util.stream.Collectors.joining(", "));
  }

  static void verify(
      final Connection migrator, final Connection runtime, final Owner owner, final Policy policy)
      throws SQLException {
    MigrationCatalogVerifier.verifyCatalog(migrator, owner, policy, true);
    MigrationEffectivePrivileges.verifyEffective(runtime, owner, policy);
  }

}
