# ADR-0019: Separate PostgreSQL cluster role provisioning from service Flyway DDL

Status: **accepted design decision (2026-11-30); partially implemented**.
T01 PostgreSQL bootstrap (#274, `4d7a1ecf`) and T02 owner-scoped Flyway/grant
tooling (#275, `d5b9cab6`) have committed source. Critical CDC publication,
business-schema V1 migrations, startup wiring and complete Local acceptance
remain unimplemented or unverified.
Scope: Fresh run-owned Local PostgreSQL; configuration and contracts
for all active services. No historical data or Flyway checksum migration,
external environment configuration or deployment acceptance (2026-12-02).
Implementation amendment (2026-12-10): the owner approved native PostgreSQL
`psql`, official Flyway CLI/API and declarative SQL grants in place of the
custom bootstrap, migration and publication Java executors. Their implementation
tests are retired; retain real business authorization, transaction and CDC
checks. The SQL callback reapplies declared grants on migration reentry instead
of the retired Java catalog-equivalence verifier. This does not certify live
Local or deferred external deployments.

Native bootstrap and publication readiness reject unsafe database/schema
authority, non-SCRAM logins, unintended default grants, wrong publication
ownership and non-owner CDC access beyond the named Outbox SELECT boundary.
The deployment's Flyway callbacks validate migrator and Local target identity
before schema history creation; validation on migrate remains enabled.

Successor specification:
[PostgreSQL and Flyway Baseline Consolidation](../plans/postgresql-flyway-baseline-consolidation-spec.md).

## Context and decision

PostgreSQL roles are **cluster-wide identities**, while business tables,
constraints, functions, indexes and per-service Flyway history are
database/schema objects. **At the 2026-11-30 decision baseline**, the existing
Java and Debezium deployment configuration shared high-privilege PostgreSQL
credentials; the then-proposed, uncommitted ADR-0017 V17 would have created a
Risk runtime role from a service schema migration and required a privileged
migrator. This is the historical rationale for the ADR-0019 supersession,
**not** a current Git/index or completed Local cutover assertion.

Since SimpleMatch has no production data or historical migration upgrade
obligation, establish the final state with fresh-service Flyway V1 migrations,
not a chain of historical data backfills.

An explicitly controlled **Database Bootstrap** phase establishes roles,
credentials references, database prerequisites and owner-scoped empty schemas.
Each service **Flyway migrator** owns only its schema and versioned DDL,
without `CREATEROLE`, superuser, arbitrary database `CREATE`, or
`REPLICATION` privileges. An **Authorization** phase grants minimum
object-specific privileges after migration and verifies effective permission
using authenticated runtime/CDC sessions. Critical Risk/Account CDC
publications are created through a separately authorized provisioning step,
**before** Debezium Connect starts. Running Debezium uses separate
non-owner replication logins with pre-created publications.

Runtime must not own any business table, schema, database, or role that lets
it gain migrator privileges via inherited membership or `SET ROLE`.
Unintended `PUBLIC` grants, new-function default `EXECUTE`, sequence access,
schema search path, role membership and Flyway history access require explicit
negative tests. In particular, Risk's Outbox allows Runtime
`SELECT, INSERT` and denies `UPDATE, DELETE, TRUNCATE` **before first
CDC observation**. The separate first-observation SHA-256 fingerprint,
Kafka identity checks, and durable-before-ACK behavior remain mandatory.

## Trade-offs and boundaries

Separating responsibilities requires a bootstrap/order gate and more
credentials, but avoids every ordinary service migrator needing the power to
create cluster-global roles. The cluster bootstrap itself is privileged and
must be owned, audited, idempotent and strictly limited. Passwords must not
appear in versioned SQL, process arguments, client/server statement/audit logs,
error traces or publicly shared artifacts. For Local T01, test the actual
environment-injected bootstrap CLI against its run-owned PostgreSQL 18.4
instance. External secret managers, SQL proxies and audit integrations are not
prerequisites unless they are part of the actual selected deployment topology;
an introduced external privileged path requires separate verification.

The owner accepted PostgreSQL 18's shared-database replication limitation:
`REPLICATION` is not scoped per table, and PostgreSQL publications do not
provide per-publication ACL-based confidentiality. Use separately scoped
credentials, controlled network access, named publications and independent
permission tests, but **never claim table-confidential replication isolation**.
Provisioning must not authorize Debezium to create publications implicitly or
use a superuser DSN.

The required startup order is **owned disposable database → privileged
bootstrap → per-owner Flyway V1 → grants/default privileges and named
publications → negative authorization probes → connectors/business workloads**.
Conflicting preexisting identities, wrong ownership, missing publications or
unverified grants block startup without automatic Flyway repair, slot reset,
database cleanup or privileged fallback.

## Historical decisions and acceptance

This ADR refines ADR-0017's Risk least-privilege intent by relocating
cluster-role creation from V17 to Database Bootstrap and integrating the
current Risk V16 content-integrity semantics in the fresh Risk V1. ADR-0016
remains the source of truth for **first-observation evidence**; ADR-0017
remains the source of truth for the **pre-observation append-only runtime
guarantee**, except its role-creation/migration ordering is superseded.

Separate service Flyway histories, `baselineOnMigrate=false`, migration
validation and `cleanDisabled=true` are retained. Only freshly created
run-owned test databases may be installed from empty. Real PostgreSQL 18.4,
`pgoutput`, Debezium, Kafka and Local verification—not a privileges-only
manifest check—must demonstrate the final behavior. No execution, commit,
push, shared-resource modification or Staging/Production rollout is
authorized by documenting the decision.
