# Native PostgreSQL provisioning and Flyway

The Local deployment uses the official PostgreSQL 18.4 `psql` client and
official Flyway 12.4.0. The former Java bootstrap, SCRAM, migration and
publication executors and their implementation-specific tests are retired.

## Deployment

- Bootstrap: `deploy/k8s/overlays/local/postgresql/bootstrap.sql` creates
  dedicated logins and owned schemas through native SQL in one psql transaction.
  Passwords arrive through the existing Secret-backed environment; no password
  is passed in process arguments or checked into SQL. The Local scripts refuse
  an incorrect database/system identifier and elevated service roles.
- Migrate: each service Job directly invokes the official Flyway CLI with
  its restricted migrator, schema, migration and authorization locations.
  The existing versioned SQL and checksums are unchanged. The service's
  `afterMigrate.sql` callback declares Runtime grants and reapplies them on
  successful reentry. It does not replay versioned migrations.
- CDC: `publications.sql` creates only the two named insert-only publications
  and restricted SELECT grants. `publication-readiness.sql` and
  `cdc-login.sql` check the actual database, source and independent logins
  before Connect starts. Neither script resets slots or offsets.

The native SQL is mounted through the Local ConfigMap. The migration image
contains only the official distribution and SQL files. Staging/production
are deferred templates and require external pre-created roles and schemas.

## Tests

This Gradle module now supplies only fixed principal names, a run identity
record and a small Testcontainers fixture that mounts and executes the same
deployment SQL. It is not a production migration or bootstrap runner.
Service tests invoke Flyway API directly under actual migrator credentials.
Retain the application authorization, transaction, Kafka replay and CDC
integration tests and the existing connector configuration contract.
No independent framework-equivalence or native tool reimplementation tests
are required. Fresh Local deployment and complete verification remain separate
acceptance gates.
