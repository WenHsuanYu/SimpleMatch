package com.simplematch.queryservice.store;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** Uses the canonical Query migration and separate owner and Runtime logins. */
public final class QueryProjectionTestDatabase {
  private QueryProjectionTestDatabase() {}

  /** Supplies the shared, migrated Query database through its Runtime login. */
  public static DriverManagerDataSource open() {
    return Shared.RUNTIME;
  }

  /** Creates an isolated database and returns its migrator for schema-level assertions. */
  public static DriverManagerDataSource openIsolated() {
    final var source = PostgresTestDatabase.create("query-service");
    Flyway.configure().dataSource(source).schemas("query_service").createSchemas(false)
        .locations("classpath:db/migration/query-service")
        .load().migrate();
    return source;
  }

  /** Supplies the canonical Runtime DSN for Spring's managed datasource. */
  public static String canonicalDsn() {
    return PostgresTestDatabase.dsn(open());
  }

  private static final class Shared {
    private static final DriverManagerDataSource RUNTIME =
        PostgresTestDatabase.runtime(openIsolated());

    private Shared() {}
  }
}
