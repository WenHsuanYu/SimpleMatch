package com.simplematch.tools.postgresql;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;

/** Checks CDC grants beyond published tables, including arbitrary schemas and sequences. */
final class PublicationNonTableRights {
  private static final Set<String> SERVICE_SCHEMAS = Set.of(
      "risk_service", "account_service", "persistence", "query_service",
      "quickfix_gateway", "unified_market_data");

  private PublicationNonTableRights() {}

  static boolean unsafeSchemaAuthority(String schema, boolean create, boolean usage,
      String ownSchema) {
    return create || (SERVICE_SCHEMAS.contains(schema) && usage != schema.equals(ownSchema))
        || (!SERVICE_SCHEMAS.contains(schema) && !systemSchema(schema)
            && !schema.equals("public") && usage);
  }

  static boolean systemSchema(String schema) {
    return schema.equals("pg_catalog") || schema.equals("pg_toast")
        || schema.equals("information_schema")
        || schema.matches("pg_(temp|toast_temp)_[0-9]+");
  }

  static void verifyNoSequenceGrants(Connection admin, String role) throws SQLException {
    final String sql = "SELECT n.nspname, has_sequence_privilege(?,c.oid,'SELECT'), "
        + "has_sequence_privilege(?,c.oid,'USAGE'), "
        + "has_sequence_privilege(?,c.oid,'UPDATE') FROM pg_class c "
        + "JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relkind='S'";
    try (var query = admin.prepareStatement(sql)) {
      for (int index = 1; index <= 3; index++) {
        query.setString(index, role);
      }
      try (var rows = query.executeQuery()) {
        while (rows.next()) {
          if (!systemSchema(rows.getString(1))
              && (rows.getBoolean(2) || rows.getBoolean(3) || rows.getBoolean(4))) {
            throw new IllegalStateException("Unexpected critical CDC sequence authority");
          }
        }
      }
    }
  }
}
