package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresBootstrap.Principal;
import com.simplematch.tools.postgresql.PostgresBootstrap.RunOwnership;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.sql.DataSource;

/** Installs an owner's Flyway history and exact Runtime grants in a run-owned database. */
public final class PostgresMigration {
  private PostgresMigration() {}

  /** The six retained schema owners; legacy projection and streamer are excluded. */
  public enum Owner {
    RISK(Principal.RISK_MIGRATOR, Principal.RISK_RUNTIME, "risk-service"),
    ACCOUNT(Principal.ACCOUNT_MIGRATOR, Principal.ACCOUNT_RUNTIME, "account-service"),
    PERSISTENCE(Principal.PERSISTENCE_MIGRATOR, Principal.PERSISTENCE_RUNTIME, "persistence"),
    QUERY(Principal.QUERY_MIGRATOR, Principal.QUERY_RUNTIME, "query-service"),
    QUICKFIX(Principal.QUICKFIX_MIGRATOR, Principal.QUICKFIX_RUNTIME, "quickfix-gateway"),
    UNIFIED(Principal.UNIFIED_MIGRATOR, Principal.UNIFIED_RUNTIME, "unified-market-data");

    private final Principal migrator;
    private final Principal runtime;
    private final String serviceId;

    Owner(final Principal migrator, final Principal runtime, final String serviceId) {
      this.migrator = migrator;
      this.runtime = runtime;
      this.serviceId = serviceId;
    }

    /** The schema name owned by this migrator. */
    public String schema() {
      return migrator.schema();
    }

    /** The fixed, non-superuser Flyway login. */
    public String migratorRole() {
      return migrator.role();
    }

    /** The fixed, non-owner application login. */
    public String runtimeRole() {
      return runtime.role();
    }

    /** The one service owning the schema, migration and application credentials. */
    public String serviceId() {
      return serviceId;
    }
  }

  /** PostgreSQL table permissions; ownership, schema CREATE and TRIGGER are never granted. */
  public enum TablePrivilege {
    SELECT, INSERT, UPDATE, DELETE
  }

  /** PostgreSQL sequence privileges, distinct from table permissions. */
  public enum SequencePrivilege {
    USAGE, SELECT, UPDATE
  }

  /** An exact table name and its least-privilege operations. */
  public record TableGrant(String name, Set<TablePrivilege> privileges) {
    /** Copies privileges to prevent later grant-policy mutation. */
    public TableGrant {
      SqlIdentifiers.checkName(name);
      privileges = Set.copyOf(privileges);
      if (privileges.isEmpty()) {
        throw new IllegalArgumentException("Empty table privileges");
      }
    }
  }

  /** An exact sequence name and its least-privilege operations. */
  public record SequenceGrant(String name, Set<SequencePrivilege> privileges) {
    /** Copies privileges to prevent later grant-policy mutation. */
    public SequenceGrant {
      SqlIdentifiers.checkName(name);
      privileges = Set.copyOf(privileges);
      if (privileges.isEmpty()) {
        throw new IllegalArgumentException("Empty sequence privileges");
      }
    }
  }

  /** A PostgreSQL function identity, including argument types, with EXECUTE permission. */
  public record FunctionGrant(String signature) {
    /** Rejects non-identifiers so policy contents cannot become SQL text. */
    public FunctionGrant {
      SqlIdentifiers.checkFunction(signature);
    }
  }

  /** Exact Runtime permission policy; objects not listed receive no Runtime privileges. */
  public record Policy(List<TableGrant> tables, List<SequenceGrant> sequences,
                       List<FunctionGrant> functions) {
    /** Copies all grants and rejects duplicates before opening any SQL transaction. */
    public Policy {
      tables = List.copyOf(tables);
      sequences = List.copyOf(sequences);
      functions = List.copyOf(functions);
      rejectDuplicates(tables.stream().map(TableGrant::name).toList());
      rejectDuplicates(sequences.stream().map(SequenceGrant::name).toList());
      rejectDuplicates(functions.stream().map(FunctionGrant::signature).toList());
      if (tables.stream().anyMatch(table -> table.name().equals("flyway_schema_history"))) {
        throw new IllegalArgumentException("Runtime cannot access Flyway history");
      }
    }

    private static void rejectDuplicates(final List<String> names) {
      final Set<String> seen = new HashSet<>();
      for (String name : names) {
        if (!seen.add(name)) {
          throw new IllegalArgumentException("Duplicate PostgreSQL object grant");
        }
      }
    }
  }

  /**
   * Migrates a bootstrapped owner as its restricted login and authorizes the Runtime login.
   *
   * <p>Caller attests the disposable database and container lifecycle independently. The
   * administrator connection is used only to verify the #274 identity; all schema DDL,
   * Flyway and grants run as the non-superuser owner. Existing successful history is
   * validated and checked for exact grant drift before a no-op rerun. This method never
   * invokes {@code clean}, {@code repair}, {@code baseline} or a privileged fallback.
   *
   * @param administrator authenticated privileged connection to the run-owned database
   * @param ownership the immutable #274 disposable database identity
   * @param migratorDataSource connection provider authenticating as this owner's migrator
   * @param runtime authenticated application connection used to verify effective privileges
   * @param owner the retained service owner
   * @param migrationLocation Flyway resource location for that owner's versioned migrations
   * @param policy exact object-specific grants required by this Runtime
   * @return number of migrations executed; zero means a verified idempotent rerun
   * @throws SQLException when PostgreSQL rejects an operation or authorization check
   */
  public static int install(final Connection administrator, final RunOwnership ownership,
      final DataSource migratorDataSource, final Connection runtime, final Owner owner,
      final String migrationLocation, final Policy policy) throws SQLException {
    Objects.requireNonNull(administrator);
    Objects.requireNonNull(ownership);
    Objects.requireNonNull(migratorDataSource);
    Objects.requireNonNull(runtime);
    Objects.requireNonNull(owner);
    Objects.requireNonNull(policy);
    if (migrationLocation == null || migrationLocation.isBlank()) {
      throw new IllegalArgumentException("Missing versioned migration location");
    }
    return MigrationExecutor.install(administrator, ownership, migratorDataSource, runtime,
        owner, migrationLocation, policy);
  }

  /**
   * Migrates one owner after an independently attested, completed #274 bootstrap Job.
   *
   * <p>The disposable Local controller must first verify the PostgreSQL Pod's original UID,
   * database and cluster identity, then observe completion of that run's bootstrap Job.
   * This entry point accepts only that recorded {@link RunOwnership}, a dedicated owner
   * migrator and an authenticated non-owner Runtime. Every JDBC connection verifies its
   * cluster system identifier and actual login. Neither session receives administrator
   * credentials or authority to create roles or access another service's schema.
   *
   * <p>Callers without that prior independent attestation must use {@link #install}.
   */
  public static int installAfterBootstrap(final RunOwnership ownership,
      final DataSource migratorDataSource, final Connection runtime, final Owner owner,
      final String migrationLocation, final Policy policy) throws SQLException {
    Objects.requireNonNull(ownership);
    Objects.requireNonNull(migratorDataSource);
    Objects.requireNonNull(runtime);
    Objects.requireNonNull(owner);
    Objects.requireNonNull(policy);
    if (migrationLocation == null || migrationLocation.isBlank()) {
      throw new IllegalArgumentException("Missing versioned migration location");
    }
    return MigrationExecutor.installAfterBootstrap(ownership, migratorDataSource, runtime,
        owner, migrationLocation, policy);
  }
}
