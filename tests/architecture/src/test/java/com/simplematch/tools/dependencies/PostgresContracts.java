package com.simplematch.tools.dependencies;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Executes the retained database contracts through JDBC rather than command-output matching. */
final class PostgresContracts {
  private PostgresContracts() {}

  static JsonNode required() throws IOException {
    try (var source = PostgresContracts.class.getResourceAsStream("/postgres-contracts.json")) {
      return new ObjectMapper().readTree(source);
    }
  }

  static void tables(Connection connection, String owner) throws IOException {
    final String schema = Principal.migratorForService(owner).schema();
    for (JsonNode table : required().get(owner).get("tables")) {
      assertTrue(
          bool(
              connection,
              "SELECT to_regclass('" + schema + "." + table.asString() + "') IS NOT NULL"),
          "Missing relation " + schema + "." + table.asString());
    }
    assertTrue(
        bool(
            connection,
            "SELECT count(*) > 0 FROM " + schema + ".flyway_schema_history WHERE success"));
    assertFalse(bool(connection, "SELECT to_regclass('public.flyway_schema_history') IS NOT NULL"));
  }

  static void plans(Connection connection, String owner) throws IOException {
    final JsonNode contract = required().get(owner);
    if (contract == null) {
      throw new IllegalArgumentException("Unknown Flyway service: " + owner);
    }
    final String schema = Principal.migratorForService(owner).schema();
    final var db = JdbcClient.create(new SingleConnectionDataSource(connection, true));
    for (JsonNode plan : contract.get("plans")) {
      final boolean exists =
          db.sql("SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = ? AND indexname = ?)")
              .params(schema, plan.get("index").asString())
              .query(Boolean.class)
              .single();
      assertTrue(exists, "Missing index " + plan.get("index"));
      // The index catalog is an explicit schema contract; planner choices are not.
      // Execute the representative read to catch invalid SQL against the current schema.
      final int columns =
          db.sql(plan.get("sql").asString())
              .query((ResultSetExtractor<Integer>) rs -> rs.getMetaData().getColumnCount());
      assertTrue(columns > 0, plan.get("description").asString());
    }
  }

  static void constraints(Connection connection) throws IOException {
    final String sql;
    try (var source =
        PostgresContracts.class.getResourceAsStream("/check-service-schema-contracts.sql")) {
      if (source == null) {
        throw new IllegalStateException("Missing /check-service-schema-contracts.sql");
      }
      sql =
          new String(source.readAllBytes(), StandardCharsets.UTF_8)
              .replace("\\set ON_ERROR_STOP on", "");
    }
    new JdbcTemplate(new SingleConnectionDataSource(connection, true)).execute(sql);
  }

  static boolean bool(Connection connection, String sql) {
    return JdbcClient.create(new SingleConnectionDataSource(connection, true))
        .sql(sql)
        .query(Boolean.class)
        .single();
  }
}
