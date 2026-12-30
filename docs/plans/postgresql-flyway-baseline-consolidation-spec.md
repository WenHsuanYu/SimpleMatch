# PostgreSQL and Flyway Baseline Consolidation — Approved Design and Implementation Plan

Status: Approved architecture and acceptance contract. Local-only development,
configuration and deployment. Fresh run-owned databases, not historical-data
or checksum migration, are the installation target. Apply the current
[L0–L3 policy](../verification/local-production-like-certification.md#spec-level-acceptance-policy)
to implementation and deployed acceptance.
Decision records:
[ADR-0018 — single five-owner architecture](../adr/0018-single-five-owner-topology-and-market-data-service.md)
and
[ADR-0019 — PostgreSQL role and schema ownership](../adr/0019-postgresql-bootstrap-role-and-schema-ownership.md).

[ADR-0022](../adr/0022-environment-topology-and-derived-capacity.md) supersedes
the original topology and capacity provisions below, including T10's fixed Book
limit and single-profile requirement. The PostgreSQL and Market Data ownership,
durability, security and Local acceptance contracts remain applicable.

## Problem Statement

SimpleMatch has no production data or historical schema-upgrade obligation.
Require reproducible least-privilege installation, with separate DDL/runtime/
CDC authority, one five-owner topology and one Market Data runtime. Preserve
business correctness, transaction boundaries, journal identity, ACK ordering,
restart and replay.

## Solution

Consolidate each **active** service's schema into an initial, versioned Flyway
migration representing the final business model. Provision independent
PostgreSQL identities for schema ownership, application runtime and critical
CDC separately; deny all unneeded access by default. Establish a
fail-closed, run-owned sequence for role/bootstrap, service Flyway, current
object grants, publications, negative authorization checks and startup.
Retire obsolete historical migration tests in favor of fresh-install and
end-to-end operational contract tests. Standardize on **five fixed Matching
owners / 400 Order Books per owner**, with the source-backed Market Data
Service as the single Market Data implementation. Retire
`STANDARD_15_150`, legacy Market Data Projection, Streamer and their
second-topic/CDC pipeline across active shared source and Local configuration.
External templates are deferred. Preserve current Local security, capacity
and operational requirements; do not deploy externally.

## User Stories

1. As a platform operator, I want an empty PostgreSQL installation to converge to
   the current service schemas without historical upgrade operations, so that
   fresh environments are deterministic.
2. As a service developer, I want each schema to have one clear owner and
   independent Flyway history, so that unrelated services do not depend on a
   shared migration sequence.
3. As a PostgreSQL operator, I want cluster-wide roles created separately from
   service DDL, so that Flyway migrators do not need `CREATEROLE`.
4. As a service developer, I want Runtime identities that cannot own or alter
   tables, so that ordinary application logic cannot bypass SQL policies.
5. As a Risk developer, I want the source Outbox to reject Runtime mutation
   before its first CDC observation, so that an event cannot be silently changed.
6. As a Risk developer, I want the first CDC Observation to retain immutable
   content evidence and Kafka position, so that replay duplicates are
   distinguishable from conflicts.
7. As a Kafka operator, I want PostgreSQL Observation committed before Kafka
   acknowledgement, so that a crash cannot mark an unrecorded event delivered.
8. As an Account developer, I want canonical UUID, venue, trading-day and
   reservation constraints directly in the initial schema, so that no
   historical in-place type or data repair is necessary.
9. As a Trade Ledger developer, I want only the active Matching Event projections
   and consumer state created, so that retired projection tables never exist.
10. As a Trading Query developer, I want the current read-model types, indexes and
    checkpoints installed directly, so that recovery is testable on a
    fresh database.
11. As a QuickFIX developer, I want the final FIX session identity and durable
    delivery schema on first installation, so that restart and replay preserve
    the current FIX contract.
12. As a Market Data developer, I want the active source-backed Book,
    inbox and snapshot generation tables isolated from retired CDC,
    so that optional market data remains independent of admission.
13. As a CDC operator, I want each connector to authenticate without the
    Flyway owner or PostgreSQL superuser credentials, so that capture cannot
    alter service tables.
14. As a security reviewer, I want SQL privileges tested with real Runtime and
    CDC sessions, so that ownership, PUBLIC grants and role membership mistakes
    are detected rather than inferred from configuration.
15. As a verification engineer, I want all external dependency tests to use
    independently owned disposable resources, so that no shared environment or
    contributor data is lost.
16. As a maintainer, I want the revised current schema and deployment contracts
    to pass source-aligned Local verification, so that the old migration
    sequence is no longer needed for confidence.
17. As a portfolio maintainer, I want one fixed five-owner Matching topology
    across active shared source and Local configuration.
18. As a Local operator, I want only Market Data, without the retired
    second Kafka topic or legacy services.
19. As a security reviewer, I want actual Local TLS/mTLS, credentials,
    network and workload security enforced.

## Implementation Decisions — approved target architecture, staged implementation

### Responsibility and privilege boundaries

| Principal | Responsibility | Allowed | Explicitly forbidden |
| --- | --- | --- | --- |
| Cluster provisioner | Create/validate database roles, credentials references, database prerequisites and initially empty service-owned schemas | Required cluster administration; isolated to a run-owned bootstrap | Reused as any Java service or Debezium runtime DSN |
| Service Flyway migrator (one per schema) | Own its schema, tables, functions and `flyway_schema_history` | DDL only in its own schema, migration-run connection | Superuser, `CREATEROLE`, `CREATEDB`, replication, DDL in other service schemas |
| Service runtime (one per owning service) | Execute normal business JDBC operations | `CONNECT`, owner-schema `USAGE`, exact table/sequence/function privileges as code requires | Schema/table ownership, schema/database `CREATE`, role membership that permits `SET ROLE` to migrator, cross-schema DML |
| Risk CDC and Account CDC (separate logins) | Read their own committed Outbox changes with `pgoutput` | `LOGIN`, PostgreSQL `REPLICATION`, own published table `SELECT` and schema `USAGE`, valid publication/slot access | Table DML/DDL, generic schema `CREATE`, `CREATE PUBLICATION`, other service data `SELECT` |
| Normal application startup | Validate initialized schema, role and publication state | Runtime startup only after all predecessor gates succeed | Automatic Flyway repair, privileged fallback DSN, destructive cleanup |

PostgreSQL `REPLICATION` is a cluster-level capability, not a table-scoped
grant. PostgreSQL 18 also has **no publication access-control privileges**:
a connected replication consumer can access another publication in the same
database. Separate login credentials and table `SELECT` checks alone do not
provide confidentiality isolation for publication contents. Restrict the
replication connection surface, inspect all publications, and explicitly
accept this PostgreSQL security boundary or isolate databases when stronger
CDC confidentiality is required. Do not claim per-table replication isolation.

Bootstrap creates owners **before** Flyway. The migrator creates business
objects as their actual owner, without receiving `CREATEROLE`. Runtime and
CDC roles are non-owners and have no powerful inherited or SET-role access.
Revocation of unintended `PUBLIC` privileges and explicit default privilege
handling must cover tables, sequences, functions, schemas and new objects.
PostgreSQL grants `EXECUTE` on new functions to `PUBLIC` by default;
the migrator's **global** default function grants must be revised before
creating functions because per-schema default `REVOKE` cannot cancel global
defaults. Existing functions need their own effective grant checks.
The post-migration authorization step grants only what current JDBC operations
need. Use catalog assertions **and real authenticated DML tests**, not merely
matching GRANT strings. Do not accidentally grant runtime access to
`flyway_schema_history`.

For critical CDC, provision named publications in a privileged, narrowly
authorized phase **after tables exist** and **before connectors start**.
The PostgreSQL publisher requires database `CREATE` to create a publication
and table ownership to add its table (or a superuser to bypass those checks).
Do not grant either power to the running Debezium connector; provision the
publication under an explicitly authorized owner/administrator.
Use `publication.autocreate.mode=disabled` and verify independent publication creation and real Debezium capture.
Retain exact approved publication/slot names and existing journal/offset guarantees. The connector
must not require a table-owner, Flyway, or PostgreSQL superuser DSN.

PostgreSQL object ownership and publication creation rights must be checked on
PostgreSQL 18.4 with real database sessions. PostgreSQL default privileges are
evaluated for the **object-creating role**, not automatically inherited from
roles it belongs to. See
https://www.postgresql.org/docs/18/sql-alterdefaultprivileges.html and
https://www.postgresql.org/docs/18/logical-replication-security.html.

### Safe dependency order

1. Verify a **new, disposable, run-owned** PostgreSQL environment and ownership
   record; do not touch the canonical cluster or any shared database.
2. Provision role metadata and **empty** schema ownership; load credentials
   through a managed secret channel with a proven no-disclosure procedure.
3. Run each service's `V1__...` Flyway migration as its **own** migrator,
   with separate Flyway history and normal validation enabled.
4. Verify owner-scoped grants/default privileges declared by V1 and bootstrap; create the Risk and
   Account publications under the approved database DDL authority.
5. Verify negative DDL/DML permission probes using real runtime/CDC logins;
   require Risk Outbox INSERT success and UPDATE/DELETE/TRUNCATE denial before
   a CDC observation. Require schema-history non-access and no escalatable role.
6. Start Debezium Connect and register critical connectors only after
   publications/roles pass; verify WAL capture, replay, original publication and
   slot identity. Start business workloads only after their own schema and
   credential gates succeed.
7. Standardize topology and Market Data across active shared source,
   test fixtures and the rendered Local overlay. Retain Local security and
   resource controls.
8. Execute the applicable PostgreSQL, CDC, static and Local L0–L3 acceptance
   with exact owned cleanup; a global aggregate is optional.

Keep plaintext and credential-equivalent material out of versioned SQL,
process argv, client logs, PostgreSQL statement/error/audit logs and shared
receipts. Verify the actual credential provisioning path.

### Failed initialization and recovery

Unknown existing role/owner/membership, incorrect grants, missing publication,
bad migration history, incorrect target schema, and a partially applied
bootstrap all **fail closed**: do not start writers/Connect; report only
redacted evidence; re-run audited idempotent operations only on the exact
run-owned environment. A failed Flyway migration is not repaired by
automatically running `flyway repair` or changing `baselineOnMigrate`.
No Kafka offset/slot/PVC resets or restoration of unrelated resources.

## Migration Consolidation Proposal

| Service | Current fresh-schema requirements |
| --- | --- |
| Risk | Outbox, admission journal, CDC lag and immutable first observation (SHA-256); restricted append-only grants |
| Account | Canonical UUID, venue/trading-day, reservation/outcome constraints, Outbox and critical consumer durability |
| Trade Ledger | Trades, order fills, Matching order projections, Event inbox/progress/quarantine |
| Trading Query | Read models, inbox/checkpoints, active reference constraints, ordinary recovery |
| QuickFIX Gateway | Durable FIX session/delivery/audit schemas and current identity sizes |
| Market Data | Independent schema and Flyway owner, generation, five-partition progress, inbox, Book and latest snapshots |

During exploration each owner has exactly one versioned V1, including runtime
grants. No historical-data preservation/backfill is required. Once a durable
database is deployed, changes require subsequent versioned migrations.
The retired legacy schemas are not migrated or upgraded: their source and
deployment callers are removed, and the active Market Data service uses one
independent owner. Only run-owned disposable databases are rebuilt.

## Testing Decisions and Reusable Acceptance Criteria

- **Primary seam:** new PostgreSQL 18.4 Testcontainer with explicit, separate
  bootstrap/migrator/runtime/CDC authenticated sessions, Flyway migration and
  JDBC catalog/behavior assertions.
- Test empty-schema install, schema-history isolation, migrate/no-op validation
  on re-entry, unexpected preexisting objects/history failure, constraint and
  index correctness; no requirement to upgrade historical V1/V15 data.
- For every runtime role, validate positive current business transactions and
  negative schema/role/other-schema attempts; exercise both `has_*_privilege`
  and actual SQLSTATE from SQL executed as the **runtime** login.
- For Risk, verify Outbox append-only **before** first observation; normal
  transactional publication; immutable first SHA-256; duplicate replay with a
  later Kafka offset; topic, partition and payload conflicts; committed
  observation before Kafka ACK; poison stops rather than skipping; lag cannot
  falsely clear.
- For Account, verify critical Outbox capture, final Matching consumer inbox,
  reservation authority and transaction rollback. For other services verify
  source offsets/inbox, read models, FIX continuity or Market Data
  history invariants relevant to the current owner.
- For CDC, use real `pgoutput`, pre-created named publication, exact slot,
  restricted Debezium login, Kafka, normal and failure-path capture. Test that
  connector startup fails when publication/privileges are missing and does not
  grant itself schema or table ownership.
- Render and statically validate Local with five Matching partitions and
  only Market Data, including required Local TLS/mTLS, Secret,
  NetworkPolicy, scheduling and publication-security policies. External
  template checks are not current acceptance criteria.
- Existing schema contract, Plan/EXPLAIN, Kubernetes manifest, real CDC,
  recovery and Local deployment tests remain the verification owners for
  **current behavior**. Tests exclusively demonstrating superseded upgrade
  paths can be retired only after replacement responsibilities are identified.

## Risks and Open Architecture Decisions

- Keep one five-owner/MDS architecture and independent schema/runtime owners.
- Privileged bootstrap, ownership, replication, publication creation and
  credential-safe logging require explicit role probes.
- Use independently owned fresh databases; never disable Flyway validation
  or clean a shared database to conceal history/checksum conflicts.
- Verify effective SQL rights through authenticated sessions, including
  owner bypass, membership, PUBLIC/default privileges and functions/sequences.
- Scale, failure recovery and complete backend acceptance require actual
  applicable evidence, not inferred proof from configuration.

## Out of Scope

- Retaining, repairing or migrating old PostgreSQL business data or Flyway
  checksums from existing shared databases; changing any such database is
  prohibited in the design phase.
- Staging/Production-specific configuration, rendering, deployment, promotion,
  capacity or security certification. Dormant templates must not require
  obsolete compatibility modules; do not weaken security or claim they remain
  deployable without future redesign.
- Rewriting Kafka identity, Matching transactions, Lease ownership,
  gRPC public Protobuf values or FIX wire contracts. The obsolete profile
  selector and its source/test callers **are** in scope; preserve the
  five-partition identity semantics and necessary business contract checks.
- Running `flyway clean` or `repair` against shared databases, resetting a
  Kafka offset or replication slot, or deleting a PVC, registry image or
  contributor's WIP.
- Automatically committing, pushing, opening a PR, changing PMD/CI rules or
  marking current Risk/Local Gate Issues done.

## Per-ticket acceptance ownership

The owning [GitHub Spec #273](https://github.com/WenHsuanYu/SimpleMatch/issues/273)
and its native child/dependency edges control ticket state. The following
specifies current independent behavioral boundaries; compatible evidence
may be shared without duplicate full deployments.
- **T01** — In a disposable PostgreSQL 18.4 database, create one dedicated
  migration identity and one runtime identity for each retained owner and
  separate critical CDC logins. Repeated provisioning is idempotent; an
  unexpected pre-existing role, ownership or membership fails closed.
  Authenticated Runtime cannot assume migrator, admin or another service role.
  Secrets do not appear in command argv, stdout/stderr, SQL logs or receipts.
- **T02** — Run a real Flyway V1 as the designated non-superuser schema owner;
  subsequent Flyway validation sees one per-schema history and makes no new
  migration. Apply object-specific post-migration grants, including function
  and identity sequence behavior. Authenticated runtime passes every required
  operation and fails negative DDL/unauthorized DML/cross-schema probes.
  No `flyway repair`, `clean` or privileged fallback.
- **T03** — Authorize a run-owned provisioning principal to create only the
  named Risk and Account Outbox publications, not `FOR ALL TABLES`. Start
  actual Debezium `pgoutput` using non-owner replication logins and
  `publication.autocreate.mode=disabled`. Prove successful Kafka delivery,
  preserved slot/publication identity, and refusal to start on absent
  publication or inadequate privileges.
- **T04** — Install Risk V1 and grants from empty, preserving first-observation integrity without data backfills or cluster-role DDL. With the actual restricted
  login, exercise normal admission transaction and Outbox INSERT; require
  SQLSTATE `42501` for UPDATE/DELETE/TRUNCATE **before** observation; prove
  first-observation fingerprint, replay, topic/partition/payload conflict,
  backlog correctness and PostgreSQL-commit-before-Kafka-ACK through the
  production consumer path.
- **T05** — Build Account's final UUID, authority, reservation and Outbox
  schema directly from empty. Preserve committed reservation outcome,
  idempotency, Matching-event inbox/progress and transaction rollback
  through real JDBC tests; prove Runtime cannot mutate the source Outbox or
  alter its tables and the restricted Account CDC login publishes normally.
- **T06** — Install only the current Trade Ledger projection/event tables.
  Run actual Matching Event consumer replay and conflict tests, including
  checkpoint and projection commit atomicity. Confirm `orders`,
  `executions` and obsolete `inbox` never exist in the new schema.
- **T07** — Install final Trading Query read models and required indexes from empty.
  Run projection replay, reference-fact constraint, invalid-data SQLSTATE,
  query-plan and authorized read tests. Prove the runtime cannot perform
  owner DDL or modify another service schema.
- **T08** — Install final durable FIX delivery, session/log and audit tables
  with final ID ranges. Verify actual FIX session identity,
  committed-next and replay behavior, live JDBC insertion and least-privilege
  login and final-schema ID range checks.
- **T09** — Dedicated Market Data schema and Flyway owner.
  Prove complete visible retained history, exact source identity, replay
  idempotency, PostgreSQL atomicity before Kafka ACK, latest Snapshot
  bootstrap, bounded gRPC delivery and ordinary restart preserving the
  committed generation. Source incompleteness fails closed. Apply
  [MDS-06](local-market-data-service-spec.md#2-acceptance-criteria-and-independent-oracles).
  Same-session destructive offline rebuild and its deployed lifecycle
  are not required under #341. No new maintenance controller or SLA.
- **T10** — Require five fixed partitions with up to 400 books per owner across native C++, Java, Market Reference, Kafka configuration and verification; preserve EventID/Offset/business semantics. No second profile.
- **T11** — Render only Market Data for Local with its required security; no separate Projection/Streamer runtime, schema, CDC or publication topic. External templates are deferred.
- **T12** — A new Local run installs PostgreSQL, identities, schemas, grants
  and publications in a declared dependency order. Inject missing/mismatched
  credentials, role membership, publication, SQL migration failure and
  privilege regression; assert downstream Kafka Connect and service workload
  startup fails closed. Read Kubernetes Secret references without exposing
  contents; no shared database, slot or PVC is modified. Render Local to
  verify one fixed topology, one Market Data implementation and its required
  TLS, credential and network security.
  Use Spring Boot's native DataSource configuration where applicable, with
  standard connection/pool properties and only necessary connection-details
  adapters. Verify restricted logins, schema identity, TLS, configuration
  precedence, transaction/ACK ordering and fail-closed startup. Flyway remains
  independently provisioned; retain the Market Data restricted pooled principal
  and transaction-level source serialization under the approved Local singleton
  model (#351/#404).
- **T13 / #286** — Complete applicable L3 backend acceptance, using compatible
  evidence of the selected real five-owner workload, public FIX, recovery,
  authorization, source identity, native task results and exact cleanup.
  Independent Standards/Spec review is required; no mandatory aggregate,
  cold build, repeated identical deployments or memory measurement.

Within each implementation ticket: RED→GREEN→REFACTOR, static/source checks,
independent Standards and Spec review; do not commit/push, open PR or modify
canonical resources without distinct authorization. Stage/commit boundaries
must respect the shared `master` WIP.

## Proportional acceptance

Use the narrowest owning seam that establishes actual behavior. One
restricted PostgreSQL/Debezium/Kafka capture suite can establish both
Risk and Account publication/slot continuity and missing-privilege/
publication rejection for #276; #277/#278 retain their business assertions.
#271 separately accepts the authorization contract without duplicate
implementation or deployment. Trading Query verifies correct indexes, constraints,
representative reads and ordinary recovery; performance-sensitive EXPLAIN
requires a justified workload, not a fixed plan node, estimate or cost.

MDS retained-source proof, ordinary recovery, source conflicts, rollback,
slow-client isolation and reconnect require actual tests, but no exhaustive
fault matrix, additional ledger, hash chain, 30-day replay or maintenance SLA.
For #285 prove actual fresh dependency startup and representative missing
critical dependency denial; other role, grant, publication and migration
failures may be established at the actual PostgreSQL/CDC seam.

Retain all applicable Local security, source completeness and critical
ownership requirements. Use L0–L3 and compatible evidence for #267/#268/
#269/#286; no fixed global Gate sequence, mandatory aggregate or memory
inventory. Record current verdicts in owning Issues. No extra attestation
database, reviewer signature service or duplicate identical workload.

Industry rationale: [Kubernetes production versus development requirements](https://kubernetes.io/docs/setup/production-environment/),
[Google SRE on simplicity](https://sre.google/sre-book/simplicity/),
[Google test pyramid](https://testing.googleblog.com/2015/04/just-say-no-to-more-end-to-end-tests.html),
[PostgreSQL EXPLAIN variability](https://www.postgresql.org/docs/18/using-explain.html),
[Kafka external-system offset coordination](https://kafka.apache.org/44/design/design/)
and [gRPC flow control](https://grpc.io/docs/guides/flow-control/).

## Further Notes

This specification does not authorize deployment or migration. Runtime event integrity is mandatory; compatibility with retired non-production schema history is not required. Track implementation and acceptance in the owning Issues.
