package com.simplematch.tools.postgresql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/** Small catalog query helpers that never interpolate untrusted SQL identifiers. */
final class BootstrapSql {
  private BootstrapSql() {}

  static boolean schemaExists(Connection admin, String schema) throws SQLException {
    return exists(admin, "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=?)", schema);
  }

  static boolean roleExists(Connection admin, String role) throws SQLException {
    return exists(admin, "SELECT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=?)", role);
  }

  static boolean exists(Connection admin, String sql, String... values) throws SQLException {
    try (PreparedStatement query = admin.prepareStatement(sql)) {
      for (int index = 0; index < values.length; index++) {
        query.setString(index + 1, values[index]);
      }
      try (ResultSet rows = query.executeQuery()) {
        return rows.next() && rows.getBoolean(1);
      }
    }
  }

  static long count(Connection admin, String sql) throws SQLException {
    try (Statement statement = admin.createStatement();
        ResultSet rows = statement.executeQuery(sql)) {
      if (!rows.next()) {
        throw new IllegalStateException("Missing PostgreSQL catalog result");
      }
      return rows.getLong(1);
    }
  }
}
