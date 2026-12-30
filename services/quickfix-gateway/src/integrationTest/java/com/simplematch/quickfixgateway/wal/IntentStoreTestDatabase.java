package com.simplematch.quickfixgateway.wal;

import com.simplematch.config.testsupport.PostgresTestDatabase;
import com.simplematch.contracts.v2.VenueMic;
import java.time.LocalDate;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/** Uses the existing isolated PostgreSQL fixture and canonical Gateway migrations. */
public final class IntentStoreTestDatabase {
  private final DriverManagerDataSource migrator = PostgresTestDatabase.create("quickfix-gateway");
  private final DriverManagerDataSource runtime;

  /** Installs the schema before opening its restricted Runtime resource. */
  public IntentStoreTestDatabase() {
    Flyway.configure().dataSource(migrator).schemas("quickfix_gateway")
        .locations("classpath:db/migration/quickfix-gateway").load().migrate();
    runtime = PostgresTestDatabase.runtime(migrator);
  }

  /** Opens another logical owner on the same committed facts. */
  public DurableIntentStore open(LocalDate day, VenueMic venue) {
    return new DurableIntentStore(new JdbcTemplate(runtime),
        new TransactionTemplate(new DataSourceTransactionManager(runtime)), day, venue);
  }

  /** The test owner uses this only to inject a database failure. */
  public JdbcTemplate migrator() {
    return new JdbcTemplate(migrator);
  }

  /** Uses the same restricted Runtime datasource for the operational audit. */
  public JdbcTemplate runtime() {
    return new JdbcTemplate(runtime);
  }

  /** Interrupts or restores connectivity for this test's isolated database. */
  public void allowRuntimeConnections(boolean allowed) {
    PostgresTestDatabase.allowRuntimeConnections(migrator, allowed);
  }
}
