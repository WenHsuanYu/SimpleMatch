# Nonprivileged PostgreSQL Flyway and Grants (#275)

This module installs a service-owned Flyway V1, followed by exact Runtime
object grants, on an exclusively owned disposable PostgreSQL 18.4 database.
It depends on the roles, empty schemas, and run marker provisioned by #274.
It neither provisions cluster-wide principals nor starts application services.

`PostgresMigration.install(...)` accepts the #274 `RunOwnership` record, a
verified administrator connection for run-identity attestation, an explicitly
authenticated owner-migrator `DataSource`, an authenticated Runtime connection,
one of the six retained `Owner` values, a Flyway resource location, and an
immutable `Policy`. Flyway uses only migrator connections; each connection is
rechecked for its login, database, cluster `system_identifier`, and role/schema
boundaries. The administrator connection never executes Flyway or Runtime grants.
There is no shared/admin DSN fallback, baseline, repair, clean, or Runtime DDL permission.

The **caller must independently attest the database/container lifecycle**:
freshness, exclusive ownership, exact Testcontainers ID and labels, run ID, and
disposal. PostgreSQL `cluster_name`, the database name, system identifier,
bootstrap marker, and owner-role checks provide additional safeguards; they
cannot establish Docker/Kubernetes ownership on their own. Never supply a
shared PostgreSQL instance or use this API as an authorization to modify one.

The policy lists table `SELECT`/`INSERT`/`UPDATE`/`DELETE`, sequence
`USAGE`/`SELECT`/`UPDATE`, and individual function `EXECUTE` grants. The
migrator applies grants only to existing objects in its schema. Catalog and
authenticated Runtime checks reject extra `PUBLIC` access, grant options,
unlisted object permissions, Flyway history access, cross-service access and
unexpected default privileges. The owner-schema Runtime `USAGE` grant must
still exist after migration, before any object grants are applied; authenticated
Runtime `USAGE` is also checked during effective-privilege verification.
Functions declared `SECURITY DEFINER` are rejected, including metadata drift
on rerun, because a function `EXECUTE` grant is not authorization to exercise
the migrator's owner privileges indirectly. The installer also rejects reserved `public` and
`simplematch_bootstrap` schema privileges, requires database `CONNECT`, and
rejects database `CREATE`/`TEMPORARY` for all bootstrap principals. The
installer also rejects unexpected database ACL grantees, database grant options,
and non-owner grants on reserved schemas. PostgreSQL identity-backed table
inserts are tested separately from direct sequence access: a permitted identity INSERT
does **not** require granting `USAGE` on its internal sequence. An explicit
`nextval()` consumer does require an appropriate sequence privilege.

Successful repeated installation validates the existing versioned migration
history, rejects pending versions and changed checksums, verifies current
grants, and executes zero new migrations. Flyway DDL and post-migration grants
are not one enclosing transaction. If migration succeeds but grants fail,
history may legitimately exist while Runtime access is still denied. Re-entry
then **fails closed**; it does not repair or silently broaden authorization.
For this disposable-only phase, diagnose the failed run and reprovision a new
independently owned disposable database, rather than invoking Flyway `repair`,
`clean`, or privileged recovery against an uncertain catalog.

Verification: `./gradlew :tools:postgresql-migration:check
:tools:postgresql-migration:postgresMigrationTest` runs the Java quality gates,
unit tests, and run-owned PostgreSQL 18.4 integration tests. The repository
`verifyPostgres` task also depends on these integration tests. The six V1s
under `src/test/resources/pg275/` are **test-only authorization fixtures**;
they are not current business schemas. The production Risk, Account,
Persistence, Query, QuickFIX and Unified Market Data consolidated V1 migrations
and service-specific grant policies belong to #277–#282. Publication and
Debezium privileges belong to #276; manifest wiring belongs to #285.
