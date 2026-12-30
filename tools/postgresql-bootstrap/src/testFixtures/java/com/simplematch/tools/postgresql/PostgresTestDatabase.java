package com.simplematch.config.testsupport;

import com.simplematch.tools.postgresql.NativePostgresFixture;
import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.postgresql.PostgresPrincipals.RunOwnership;
import java.net.URI;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.Objects;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Supplies isolated PostgreSQL databases to tests that exercise actual persistence behavior. */
public final class PostgresTestDatabase {
  private PostgresTestDatabase() {}

  /**
   * Clones the bootstrapped, empty owner schemas in the test-owned container.
   *
   * <p>The caller runs its canonical Flyway migrations. One container serves the test JVM, and
   * Testcontainers removes its resources when the JVM exits. Each call has a separate database.
   *
   * @param service service identity whose schema is selected on connections
   * @return the selected non-superuser migrator datasource for the new isolated database
   * @throws IllegalStateException if database creation fails
   */
  public static DriverManagerDataSource create(String service) {
    final Principal owner = Principal.migratorForService(service);
    final Principal runtime = principal(owner.schema() + "_runtime");
    final var container = Fixture.CONTAINER;
    final String database = "simplematch_test_" + UUID.randomUUID().toString().replace("-", "");
    try {
      final var adminJdbc =
          new JdbcTemplate(
              new DriverManagerDataSource(
                  url("postgres"), container.getUsername(), container.getPassword()));
      adminJdbc.execute("CREATE DATABASE " + database + " TEMPLATE " + container.getDatabaseName());
      adminJdbc.execute("REVOKE ALL ON DATABASE " + database + " FROM PUBLIC");
      adminJdbc.execute("GRANT CONNECT ON DATABASE " + database
          + " TO " + owner.role() + ", " + runtime.role());
    } catch (DataAccessException failure) {
      throw new IllegalStateException(
          "Cannot create an isolated PostgreSQL test database", failure);
    }
    // A cloned database is not the original run-owned bootstrap target.
    try {
      new JdbcTemplate(
              new DriverManagerDataSource(
                  url(database), container.getUsername(), container.getPassword()))
          .execute("DROP SCHEMA simplematch_bootstrap CASCADE");
    } catch (DataAccessException failure) {
      throw new IllegalStateException("Cannot prepare the isolated PostgreSQL database", failure);
    }
    return source(url(database), owner);
  }

  /** Returns the corresponding restricted Runtime login for a fixture-created database. */
  public static DriverManagerDataSource runtime(DriverManagerDataSource migrator) {
    final Principal owner = principal(migrator.getUsername());
    final String jdbcUrl = java.util.Objects.requireNonNull(migrator.getUrl());
    final String database = URI.create(jdbcUrl.substring(5)).getPath().substring(1);
    if (!owner.role().endsWith("_migrator")
        || !java.util.Objects.equals(migrator.getPassword(),
            new String(Fixture.PASSWORDS.get(owner)))
        || !database.matches("simplematch_test_[0-9a-f]{32}")
        || !jdbcUrl.equals(url(database))) {
      throw new IllegalArgumentException("Expected a fixture-owned migrator datasource");
    }
    return source(migrator.getUrl(), principal(owner.schema() + "_runtime"));
  }

  /** Denies or restores fresh Runtime connections to this fixture-owned database only. */
  public static void allowRuntimeConnections(DriverManagerDataSource migrator, boolean allowed) {
    final DriverManagerDataSource runtime = runtime(migrator);
    final String database = URI.create(
        java.util.Objects.requireNonNull(runtime.getUrl()).substring(5)).getPath().substring(1);
    final var container = Fixture.CONTAINER;
    try {
      final String permission =
          allowed ? "GRANT CONNECT ON DATABASE " : "REVOKE CONNECT ON DATABASE ";
      final String recipient = allowed ? " TO " : " FROM ";
      new JdbcTemplate(
              new DriverManagerDataSource(
                  url("postgres"), container.getUsername(), container.getPassword()))
          .execute(permission + database + recipient + runtime.getUsername());
    } catch (DataAccessException failure) {
      throw new IllegalStateException("Cannot change fixture Runtime connectivity", failure);
    }
  }

  private static Principal principal(String role) {
    return Arrays.stream(Principal.values()).filter(value -> value.role().equals(role))
        .findFirst().orElseThrow(() -> new IllegalArgumentException("Unknown service role"));
  }

  private static String url(String database) {
    final var container = Fixture.CONTAINER;
    return container.getJdbcUrl().replace("/" + container.getDatabaseName(), "/" + database);
  }

  private static DriverManagerDataSource source(String url, Principal principal) {
    final var source = new DriverManagerDataSource(url, principal.role(),
        new String(Fixture.PASSWORDS.get(principal)));
    source.setSchema(principal.schema());
    return source;
  }

  /**
   * Supplies the canonical PostgreSQL DSN for a Spring test using a fixture-created datasource.
   *
   * @param source datasource returned by {@link #create(String)}
   * @return PostgreSQL URI with the fixture's generated connection credentials
   */
  public static String dsn(DriverManagerDataSource source) {
    return java.util.Objects.requireNonNull(source.getUrl()).replace("jdbc:postgresql://",
        "postgresql://" + source.getUsername() + ":" + source.getPassword() + "@");
  }

  private static final class Fixture {
    private static final EnumMap<Principal, char[]> PASSWORDS = passwords();
    private static final PostgreSQLContainer CONTAINER = start();

    private Fixture() {}

    private static PostgreSQLContainer start() {
      final UUID run = UUID.randomUUID();
      final String database = "simplematch_run_" + run.toString().replace("-", "");
      final var container = new PostgreSQLContainer("postgres:18.4")
          .withDatabaseName(database)
          .withCommand("postgres", "-c", "cluster_name=" + database)
          .withUsername("test_owner")
          .withPassword(UUID.randomUUID().toString())
          .withLabel("simplematch.test", "postgres-fixture");
      try {
        NativePostgresFixture.prepare(container, PASSWORDS);
        container.start();
        final String identifier;
        try (var connection = container.createConnection("")) {
          identifier =
              JdbcClient.create(new SingleConnectionDataSource(connection, true))
                  .sql("SELECT system_identifier::text FROM pg_control_system()")
                  .query(String.class)
                  .single();
        }
        NativePostgresFixture.run(container, new RunOwnership(run, database, identifier),
            "bootstrap.sql");
        return container;
      } catch (Exception | Error failure) {
        try {
          container.close();
        } catch (RuntimeException cleanupFailure) {
          failure.addSuppressed(cleanupFailure);
        }
        throw new IllegalStateException("Cannot bootstrap the PostgreSQL test container", failure);
      }
    }

    private static EnumMap<Principal, char[]> passwords() {
      final var passwords = new EnumMap<Principal, char[]>(Principal.class);
      for (Principal principal : Principal.values()) {
        passwords.put(principal, UUID.randomUUID().toString().toCharArray());
      }
      return passwords;
    }
  }
}
