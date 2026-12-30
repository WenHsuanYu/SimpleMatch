package com.simplematch.tools.dependencies;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Checks the selected service's indexes and representative reads on a live database. */
@Tag("live")
class PostgresQueryPlansTest {
  @Test
  void selectedServiceHasRequiredIndexesAndExecutableReads() throws Exception {
    final String owner = PostgresConnections.required("SIMPLEMATCH_PLAN_SERVICE");
    if (!PostgresContracts.required().has(owner)) {
      throw new IllegalArgumentException("Unknown Flyway service: " + owner);
    }
    try (var connection = PostgresConnections.plans().getConnection()) {
      PostgresContracts.plans(connection, owner);
    }
  }
}
