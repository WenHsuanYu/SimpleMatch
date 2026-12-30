package com.simplematch.tradingquery.store;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** Uses the canonical Query migration and separate owner and Runtime logins. */
public final class ProjectionTestDatabase {
  private ProjectionTestDatabase() {}

  /** Supplies the shared, migrated Query database through its Runtime login. */
  public static DriverManagerDataSource open() {
    return Shared.RUNTIME;
  }

  /** Supplies the owner of the shared disposable test database. */
  public static DriverManagerDataSource migrator() {
    return Shared.MIGRATOR;
  }

  /** Clears only the shared disposable test database with its migrator credentials. */
  public static void clear() {
    new JdbcTemplate(Shared.MIGRATOR).execute(
        """
        TRUNCATE query_service.execution_read_model, query_service.order_read_model,
          query_service.account_summary_read_model, query_service.account_capacity_read_model,
          query_service.projection_inbox,
          query_service.projection_checkpoint,
          query_service.query_credentials, query_service.query_principal_account_grants,
          query_service.query_principals
        """);
  }

  /** Creates an isolated database and returns its migrator for schema-level assertions. */
  public static DriverManagerDataSource openIsolated() {
    final var source = PostgresTestDatabase.create("trading-query");
    Flyway.configure().dataSource(source).schemas("query_service").createSchemas(false)
        .locations("classpath:db/migration/trading-query")
        .load().migrate();
    return source;
  }

  private static final class Shared {
    private static final DriverManagerDataSource MIGRATOR = openIsolated();
    private static final DriverManagerDataSource RUNTIME = PostgresTestDatabase.runtime(MIGRATOR);

    private Shared() {}
  }
}
