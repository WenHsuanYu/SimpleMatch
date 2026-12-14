package com.simplematch.tools.postgresql;

import com.simplematch.tools.postgresql.PostgresPrincipals.Principal;
import com.simplematch.tools.postgresql.PostgresPrincipals.RunOwnership;
import java.util.List;
import java.util.Map;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

/** Supplies the deployment's SQL files to an owned Testcontainers PostgreSQL instance. */
public final class NativePostgresFixture {
  private static final List<String> SCRIPTS = List.of(
      "owned-database.sql", "verify-identity.sql", "verify-authority.sql", "bootstrap.sql",
      "publications.sql", "publication-readiness.sql", "cdc-login.sql");

  private NativePostgresFixture() {}

  /** Configures the disposable database before startup. */
  public static void prepare(PostgreSQLContainer postgres, Map<Principal, char[]> passwords) {
    passwords.forEach((principal, password) ->
        postgres.withEnv("SIMPLEMATCH_PG_" + principal.name() + "_PASSWORD", new String(password)));
    for (String script : SCRIPTS) {
      postgres.withCopyFileToContainer(MountableFile.forClasspathResource(script),
          "/tmp/simplematch-sql/" + script);
    }
  }

  /** Runs the same native psql transaction used by the Local deployment. */
  public static void run(PostgreSQLContainer postgres, RunOwnership ownership, String script)
      throws Exception {
    if (!SCRIPTS.contains(script)) {
      throw new IllegalArgumentException("Unknown PostgreSQL fixture script");
    }
    final var result = postgres.execInContainer("psql", "-X", "-q", "--no-password",
        "-U", postgres.getUsername(), "-d", ownership.database(),
        "-v", "ON_ERROR_STOP=1", "--single-transaction",
        "-v", "run_id=" + ownership.runId(),
        "-v", "database=" + ownership.database(),
        "-v", "system_identifier=" + ownership.systemIdentifier(),
        "--file=/tmp/simplematch-sql/" + script);
    if (result.getExitCode() != 0) {
      throw new IllegalStateException("Native PostgreSQL " + script + " failed: exit "
          + result.getExitCode());
    }
  }

  /** Authenticates the CDC role over TCP using the deployment's own login SQL. */
  public static void verifyCdcLogin(
      PostgreSQLContainer postgres, RunOwnership ownership, Principal principal) throws Exception {
    if (principal != Principal.RISK_CDC && principal != Principal.ACCOUNT_CDC) {
      throw new IllegalArgumentException("Expected a CDC principal");
    }
    final var result = postgres.execInContainer("sh", "-ec",
        "export PGPASSWORD=\"$(printenv \"$1\")\"; shift; exec psql \"$@\"",
        "psql", "SIMPLEMATCH_PG_" + principal.name() + "_PASSWORD",
        "-X", "-q", "--no-password", "-h", "127.0.0.1",
        "-U", principal.role(), "-d", ownership.database(),
        "-v", "ON_ERROR_STOP=1", "--single-transaction",
        "-v", "database=" + ownership.database(),
        "-v", "system_identifier=" + ownership.systemIdentifier(),
        "-v", "role=" + principal.role(), "-v", "schema=" + principal.schema(),
        "--file=/tmp/simplematch-sql/cdc-login.sql");
    if (result.getExitCode() != 0) {
      throw new IllegalStateException("Native PostgreSQL CDC login failed: exit "
          + result.getExitCode());
    }
  }
}
