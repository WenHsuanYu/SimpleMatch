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

## T03 critical CDC publication phase (#276)

After the Risk and Account service Flyway migrations install their respective
outbox tables, execute the one-shot Gradle task
`:tools:postgresql-bootstrap:postgresPublicationProvision` with the same
attested run identity, database, system identifier, administrator JDBC URL and
administrator username/password injected through the T01 bootstrap variables.
Keep credentials outside SQL files, process arguments, Gradle properties,
repository files and logs. The phase never requires CDC login passwords.

This administrator phase grants SELECT on exactly the respective Outbox tables
to the preexisting `risk_service_cdc` and `account_service_cdc` login roles,
then creates these insert-only publications:

| Publication | Published table | Original connector slot |
| --- | --- | --- |
| `dbz_risk_service_outbox` | `risk_service.outbox` | `risk_service_outbox` |
| `dbz_account_service_outbox` | `account_service.outbox` | `account_service_outbox` |

The transaction checks the original run-owned database and its cluster identity,
both migrator-owned Outbox tables, non-owner CDC role privileges, and exact
publication definitions. Reentry permits only a fully matching two-publication
catalog. Missing, extra, filtered, broad or altered publications fail closed;
the command does not recreate or reset any existing replication slot or Kafka
offset. Call `PostgresPublications.verify(admin, ownership)` as a separate
read-only startup gate after provisioning. Required Local dependency order:
bootstrap, service Flyway V1, object grants, named publications, authenticated
negative/positive authorization probes, then connector registration.

Local Connect reads separate Risk/Account CDC credentials from
`simplematch-kafka-connect-secrets` through dedicated user/password environment
keys. The publication phase does not create Kubernetes Secrets; the run-owned
secret injection and orchestration gate must exist independently. Both Compose
connector JSON files and the two Kubernetes ConfigMaps now set
`publication.autocreate.mode=disabled`, preserving the original publication
and slot identities. Missing publication/privileges must make connector startup
fail, without allowing the connector to repair missing DDL.

After `postgresPublicationProvision` and the owner-specific Flyway/grant
checks, invoke the separate `postgresPublicationReadiness` Gradle task with
the bootstrap run-identity/JDBC environment above and the dedicated
`RISK_SERVICE_POSTGRES_USER`, `RISK_SERVICE_POSTGRES_PASSWORD`,
`ACCOUNT_SERVICE_POSTGRES_USER`, and
`ACCOUNT_SERVICE_POSTGRES_PASSWORD` values. It independently authenticates
both restricted CDC sessions against the same attested PostgreSQL 18.4
database; validates session/current identities, cluster identity and direct
Outbox SELECT; and requires both exact publications without creating or
changing any publication, grant, slot or offset. Failures exit nonzero with
generic output and cannot fall back to administrator credentials. This task is
a prerequisite of connector registration, not a substitute for the
orchestrator's ordering guarantee.

The existing Local Kubernetes deployment entrypoint must still enforce
completion of bootstrap, owner Flyway, grants, publication provisioning and
readiness before starting Connect and registering connectors. That entrypoint
and Secret creation are separately owned by #285. The isolated
`:tools:dependency-tests:cdcTest` suite now includes a critical CDC case with
real PostgreSQL 18.4, Debezium 3.6.0.Final and Kafka 4.4.0: it checks
authenticated nonowner Risk/Account connector logins, first Outbox capture,
unchanged publication and slot names, and crash-induced valid redelivery.
Three separately owned PostgreSQL instances prove missing publication, broad
publication definition, and revoked Outbox SELECT fail the preregistration gate. These checks
do not certify the deployed #285 prestart order, secret injection, or full
Local `verifyAll`.

The critical CDC transport fixture uses `PostgresBootstrap` (#274), then
`PostgresMigration` (#275) to install the actual Risk and Account fresh V1
migrations (#277/#278) as their dedicated nonprivileged migrators. It applies
`RiskRuntimeGrants.current()` and `AccountRuntimeGrants.current()` before the
privileged publication phase and authenticated readiness check. No elevated
database authority is granted to CDC roles; Connect registers only their
dedicated credentials. Both critical RF1/RF3 recovery fixtures use this same
restricted provisioning path. The critical CDC suite does not invoke the
retired Market Data capture fixture; #284 owns cleanup of remaining legacy
callers outside this suite. These disposable tests prove the module-level
migration and capture path, not deployed Local orchestration.

If publication provisioning or verification fails, preserve the original
failure and report cleanup failures separately using SQLSTATE-only diagnostics.
Discard the administrator connection if rollback or auto-commit restoration
fails. Do not restore auto-commit after a failed rollback: doing so may commit
pending work in an unresolved transaction.

PostgreSQL `REPLICATION` is a cluster-level role attribute. Publications
have no per-publication ACL isolation: a replication consumer can access a
different publication in the same database, notwithstanding ordinary table
SELECT restrictions. Dedicated CDC credentials and SQL grants do not establish
per-table logical-replication confidentiality; database/network isolation is
required for that stronger boundary.

The disposable PostgreSQL 18.4 test task is
`:tools:postgresql-bootstrap:postgresPublicationsTest`. The ordinary module
`test` task checks the source-controlled CDC credential references and the
readiness CLI's non-disclosing error exit without Docker. The focused #276
live CDC assertions are in
`OutboxCdcIntegrationTest.dedicatedCriticalCdcLoginsCaptureAndReplayOnRealPostgresConnectKafka`
and `criticalConnectorStartupRefusesMissingPublicationOrRevokedSelect`.
Their source-local success is not equivalent to the deployed full Local gate.
