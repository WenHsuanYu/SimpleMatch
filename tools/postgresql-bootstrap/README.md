# Disposable PostgreSQL Bootstrap (#274)

This command creates the initial cluster-wide login roles, six empty service
schemas, and a run identity record. It does **not** execute Flyway, grant
business-table permissions, create publications or slots, or deploy services.
Subsequent tickets own those stages.

The operator must first create an **exclusively owned, fresh PostgreSQL 18.4
instance** and attest its lifecycle separately (for example by retaining the
exact Testcontainers container ID and run label). The command checks the
database name and PostgreSQL system identifier, but **cannot itself establish
Docker or Kubernetes resource ownership**. Never point it at a shared cluster.

The expected database name is `simplematch_run_<run_uuid_without_hyphens>`.
The owner must start the **server** with PostgreSQL parameter
`-c cluster_name=<run_owned_database_name>`. The recognized `cluster_name`
setting must originate from the server command line, not an SQL session or
client connection option. This supplements, rather than replaces, independent
resource ownership attestation.
Read `system_identifier::text` from `pg_control_system()` through the verified
administrator connection. Inject these environment values through a controlled
secret mechanism, **not command arguments, Gradle properties, a checked-in
file, or any `.env`/secret file in this repository**:

* `SIMPLEMATCH_BOOTSTRAP_RUN_ID` (UUID)
* `SIMPLEMATCH_BOOTSTRAP_DATABASE` (owned database name)
* `SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER` (PostgreSQL cluster identifier)
* `SIMPLEMATCH_BOOTSTRAP_JDBC_URL` (administrator JDBC URL)
* `SIMPLEMATCH_BOOTSTRAP_ADMIN_USER` and `SIMPLEMATCH_BOOTSTRAP_ADMIN_PASSWORD`
* `SIMPLEMATCH_PG_<PRINCIPAL>_PASSWORD` for each `PostgresBootstrap.Principal`
  enum member, including six migrators, six runtimes, and two CDC logins

The fourteen principal credentials must be pairwise distinct after PostgreSQL
SASLprep normalization. The bootstrap validates this before starting SQL
transactions, so reusing a Runtime password for a Migrator or CDC login is a
hard failure. The Local fixture additionally checks that its administrator
credential differs from the fourteen injected credentials. An operator using a
different credential source must establish that separation independently:
the bootstrap cannot recover the administrator password from an existing JDBC
connection.

Run the installed Java application with **no arguments**. Do not enable SQL
trace or JDBC driver tracing for the bootstrap process. The application
precomputes SCRAM-SHA-256 verifiers locally; it does not transmit plaintext
credentials in role DDL. Before any password-changing SQL, the privileged
transaction temporarily disables PostgreSQL statement/error/parameter logging.
The bootstrap rejects preloaded server extensions and `pgaudit` because their
logging behavior has not been certified for this secret path. An operator must
also keep any external SQL proxy, audit interceptor, connection pool and
application-level query recorder outside the privileged provisioning channel.

The bootstrap refuses a nonempty unmarked database, colliding role, incorrect
run identity, elevated privilege, wrong schema owner, unexpected membership,
unmatched password, grant-option escalation or PUBLIC privilege drift. It also
rejects unexpected ordinary schemas whose names resemble PostgreSQL temporary
namespaces. It never drops existing roles, schemas, databases, publications or
slots. The run marker is
`simplematch_bootstrap.identity` and is not part of service Flyway history.
Runtime logins have only CONNECT and owner-schema USAGE at this stage;
post-Flyway authorization must grant exact object privileges before startup.

Risk and Account CDC logins have PostgreSQL's cluster-level `REPLICATION`
attribute. PostgreSQL 18 does not enforce confidentiality by publication:
the separate CDC logins are **not** a per-publication access-control boundary.
Network isolation and publication provisioning remain separate requirements.

For isolated verification run
`./gradlew :tools:postgresql-bootstrap:postgresBootstrapTest`. The tests start and
dispose only their own PostgreSQL 18.4 containers. They validate real logins,
SQL privilege rejection, initial ownership, rerun/rejection, and log redaction
with `log_statement=all`. The ordinary module `test` task is Docker-free.

## Local T01 credential-channel acceptance

Issue #274 accepts an **isolated Local PostgreSQL 18.4 bootstrap**, not a
Staging/Production deployment. The integration suite starts the real CLI with
`ProcessBuilder.environment()` and synthetic, independent credentials against
its run-owned PostgreSQL container. This is the Local credential-injection
mechanism under test; an external secret-management product is **not required**.

Retain source-aligned, redacted evidence for the actual Local test run:

1. **Ownership:** Source revision and effective source hashes, PostgreSQL 18.4
   image identity, run-owned container ID/labels, database identity and observed
   `pg_control_system()` system identifier. Confirm `cluster_name` originated
   from the server command line. Dispose only the test's owned resources.
2. **Credential separation:** Fourteen pairwise-distinct principal passwords
   after SASLprep, a different synthetic administrator password, and environment
   injection into the launched CLI. Do not expose passwords, verifiers or
   password hashes in arguments, Gradle properties, SQL files or receipts.
3. **Actual Local SQL path:** The test starts `PostgresBootstrapMain` through
   pgJDBC and targets the owned Testcontainer. Verify that the tested server has
   no preloaded libraries or `pgaudit` extension and record its logging settings.
   The bootstrap code rejects such instrumentation, but this test does not inject
   every prohibited server configuration or attest routes outside its topology.
4. **Redaction:** Check the actual child launch command, child stdout/stderr,
   and the test server's statement/error logs for password or verifier leakage;
   verify rejected input is redacted. Child OS argument sampling is best-effort
   because a short-lived process may exit before its arguments can be read.
5. **Lifecycle:** Record test outcomes and the owned resource cleanup result.
   Do not clean up unknown or unrelated resources.

If a **future deployed environment actually introduces** an external injector,
SQL proxy, query recorder, audit interceptor, log forwarding or a connection
pool on the privileged path, verify that concrete integration before using it
for a privileged bootstrap. Do not claim it is present, absent or certified
from this Local test. These unplanned external integrations do **not** block
#274's Local T01 module acceptance. The module PASS does not by itself certify
the subsequent Flyway/CDC stages or the complete Local `verifyAll` run.
