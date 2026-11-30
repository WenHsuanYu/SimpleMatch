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
hard failure. The external secret manager must also ensure that **the privileged
administrator password is distinct from every service password**, because a
JDBC connection cannot recover its authenticated password for comparison.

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
