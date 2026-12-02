package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresMigration.Owner;
import com.simplematch.tools.postgresql.PostgresMigration.Policy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Verifies exact relation and function ownership and grants in the PostgreSQL catalog. */
final class MigrationCatalogVerifier {
  private MigrationCatalogVerifier() {}

  static void verifyCatalog(Connection migrator, Owner owner, Policy policy,
      boolean grantsInstalled) throws SQLException {
    final boolean exactCdcPublications = grantsInstalled
        && (owner == Owner.RISK || owner == Owner.ACCOUNT)
        && PostgresPublications.hasExactCriticalPublications(migrator);
    final Map<String, Set<String>> expectedTables = new HashMap<>();
    for (var table : policy.tables()) {
      expectedTables.put(table.name(), names(table.privileges()));
    }
    final Map<String, Set<String>> expectedSequences = new HashMap<>();
    for (var sequence : policy.sequences()) {
      expectedSequences.put(sequence.name(), names(sequence.privileges()));
    }
    final Set<String> seenTables = new HashSet<>();
    final Set<String> seenSequences = new HashSet<>();
    final String relations = "SELECT c.relname, c.relkind, pg_get_userbyid(c.relowner), "
        + "CASE WHEN a.grantee=0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END, "
        + "a.privilege_type, a.is_grantable "
        + "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        + "LEFT JOIN LATERAL aclexplode(c.relacl) a ON TRUE "
        + "WHERE n.nspname=? AND c.relkind IN ('r','p','v','m','f','S')";
    try (var sql = migrator.prepareStatement(relations)) {
      sql.setString(1, owner.schema());
      try (var rows = sql.executeQuery()) {
        while (rows.next()) {
          verifyRelation(rows, owner, expectedTables, expectedSequences,
              seenTables, seenSequences, grantsInstalled, exactCdcPublications);
        }
      }
    }
    if (!seenTables.containsAll(expectedTables.keySet())
        || !seenTables.contains("flyway_schema_history")
        || !seenSequences.containsAll(expectedSequences.keySet())) {
      throw new IllegalStateException("Required migration object missing");
    }
    verifyColumnGrants(migrator, owner);
    verifyFunctions(migrator, owner, policy, grantsInstalled);
  }

  private static void verifyColumnGrants(Connection migrator, Owner owner) throws SQLException {
    final String query = "SELECT EXISTS (SELECT 1 FROM pg_attribute a "
        + "JOIN pg_class c ON c.oid=a.attrelid "
        + "JOIN pg_namespace n ON n.oid=c.relnamespace "
        + "WHERE n.nspname=? AND a.attnum>0 AND NOT a.attisdropped "
        + "AND a.attacl IS NOT NULL)";
    try (var sql = migrator.prepareStatement(query)) {
      sql.setString(1, owner.schema());
      try (var rows = sql.executeQuery()) {
        if (!rows.next() || rows.getBoolean(1)) {
          throw new IllegalStateException("Unexpected column-level service privilege");
        }
      }
    }
  }

  private static void verifyRelation(ResultSet rows, Owner owner,
      Map<String, Set<String>> expectedTables, Map<String, Set<String>> expectedSequences,
      Set<String> seenTables, Set<String> seenSequences, boolean grantsInstalled,
      boolean exactCdcPublications)
      throws SQLException {
    final String name = rows.getString(1);
    final boolean sequence = "S".equals(rows.getString(2));
    if (!owner.migratorRole().equals(rows.getString(3))) {
      throw new IllegalStateException("Unexpected migration relation owner");
    }
    (sequence ? seenSequences : seenTables).add(name);
    final String privilege = rows.getString(5);
    if (privilege == null || owner.migratorRole().equals(rows.getString(4))) {
      return;
    }
    final var planned = (sequence ? expectedSequences : expectedTables)
        .getOrDefault(name, Set.of());
    if (!allowedRelationGrant(rows, owner, grantsInstalled, name, privilege, planned,
        exactCdcPublications)) {
      throw new IllegalStateException("Unexpected service object privilege");
    }
  }

  private static boolean allowedRelationGrant(ResultSet rows, Owner owner,
      boolean grantsInstalled, String name, String privilege, Set<String> planned,
      boolean exactCdcPublications)
      throws SQLException {
    if (!grantsInstalled || rows.getBoolean(6) || "flyway_schema_history".equals(name)) {
      return false;
    }
    if (owner.runtimeRole().equals(rows.getString(4))) {
      return planned.contains(privilege);
    }
    return exactCdcPublications && "outbox".equals(name) && "SELECT".equals(privilege)
        && ((owner == Owner.RISK && "risk_service_cdc".equals(rows.getString(4)))
            || (owner == Owner.ACCOUNT && "account_service_cdc".equals(rows.getString(4))));
  }

  private static void verifyFunctions(Connection migrator, Owner owner, Policy policy,
      boolean grantsInstalled) throws SQLException {
    final Set<Long> enabled = resolveFunctions(migrator, owner, policy);
    final Set<Long> visited = inspectFunctions(migrator, owner, enabled, grantsInstalled);
    if (!visited.containsAll(enabled)) {
      throw new IllegalStateException("Migration function outside owner schema");
    }
  }

  private static Set<Long> resolveFunctions(Connection migrator, Owner owner, Policy policy)
      throws SQLException {
    final Set<Long> enabled = new HashSet<>();
    for (var function : policy.functions()) {
      try (var sql = migrator.prepareStatement("SELECT to_regprocedure(?)::oid")) {
        sql.setString(1, owner.schema() + "." + function.signature());
        try (var rows = sql.executeQuery()) {
          if (!rows.next() || rows.getObject(1) == null) {
            throw new IllegalStateException("Required migration function missing");
          }
          enabled.add(rows.getLong(1));
        }
      }
    }
    return enabled;
  }

  private static Set<Long> inspectFunctions(Connection migrator, Owner owner, Set<Long> enabled,
      boolean grantsInstalled) throws SQLException {
    final Set<Long> visited = new HashSet<>();
    final String query = "SELECT p.oid, pg_get_userbyid(p.proowner), "
        + "CASE WHEN a.grantee=0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END, "
        + "a.privilege_type, a.is_grantable, p.prosecdef "
        + "FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace "
        + "LEFT JOIN LATERAL "
        + "aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) a ON TRUE "
        + "WHERE n.nspname=?";
    try (var sql = migrator.prepareStatement(query)) {
      sql.setString(1, owner.schema());
      try (var rows = sql.executeQuery()) {
        while (rows.next()) {
          verifyFunctionRow(rows, owner, enabled, grantsInstalled, visited);
        }
      }
    }
    return visited;
  }

  private static void verifyFunctionRow(ResultSet rows, Owner owner, Set<Long> enabled,
      boolean grantsInstalled, Set<Long> visited) throws SQLException {
    final long functionId = rows.getLong(1);
    visited.add(functionId);
    if (!owner.migratorRole().equals(rows.getString(2))) {
      throw new IllegalStateException("Unexpected migration function owner");
    }
    if (rows.getBoolean(6)) {
      throw new IllegalStateException("SECURITY DEFINER functions require explicit review");
    }
    final String grantedRole = rows.getString(3);
    if (rows.getString(4) == null || owner.migratorRole().equals(grantedRole)) {
      return;
    }
    if (!allowedFunctionGrant(rows, owner, grantsInstalled, enabled, functionId,
        grantedRole)) {
      throw new IllegalStateException("Unexpected service function privilege");
    }
  }

  private static boolean allowedFunctionGrant(ResultSet rows, Owner owner,
      boolean grantsInstalled, Set<Long> enabled, long functionId, String grantedRole)
      throws SQLException {
    return grantsInstalled && enabled.contains(functionId)
        && owner.runtimeRole().equals(grantedRole)
        && "EXECUTE".equals(rows.getString(4)) && !rows.getBoolean(5);
  }

  static Set<String> names(Set<? extends Enum<?>> privileges) {
    final Set<String> names = new HashSet<>();
    for (var privilege : privileges) {
      names.add(privilege.name());
    }
    return names;
  }

}
