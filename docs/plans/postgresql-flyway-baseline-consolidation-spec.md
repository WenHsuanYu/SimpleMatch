# PostgreSQL and Flyway Baseline Consolidation — Approved Design and Implementation Plan

Status: **APPROVED TARGET / PARTIAL LOCAL ACCEPTANCE**. Current scope is
Local-only development, configuration, deployment and acceptance; external
Staging/Production promotion is deferred. Fresh run-owned databases are the
target, not upgrades of historical data or Flyway checksums. PostgreSQL
bootstrap, isolated Flyway/runtime grants tooling, service-owned fresh V1
migrations and critical CDC publication provisioning are present in source.
The required full authorization, connector readiness, current five-owner/
Unified deployment convergence and complete Local `verifyAll` certification
remain independently gated; the existence of these files does not close them.
Decision records:
[ADR-0018 — single five-owner architecture](../adr/0018-single-five-owner-topology-and-unified-market-data.md)
and
[ADR-0019 — PostgreSQL role and schema ownership](../adr/0019-postgresql-bootstrap-role-and-schema-ownership.md).

## Problem Statement

SimpleMatch has not entered production and has no historical business data or
deployed schema history that must remain upgradeable. Its Flyway migrations
nonetheless include intermediate table shapes, backfills, compatibility repairs,
and retired Market Data components. Shared PostgreSQL credentials also combine
schema DDL, service runtime, and Debezium capture authority. The old
`STANDARD_15_150` topology still duplicates the canonical
five-owner architecture in code and Staging/Production configuration.

The goal is a reproducible, least-privilege **fresh installation**, not an
arbitrary reduction in Flyway version numbers. Preservation of future business
correctness, transaction boundaries, journal identities, Kafka acknowledgement
ordering, and restart/replay contracts is mandatory. Retaining compatibility
with an unused historical schema is not.

## Solution

Consolidate each **active** service's schema into an initial, versioned Flyway
migration representing the final business model. Provision independent
PostgreSQL identities for schema ownership, application runtime and critical
CDC separately; deny all unneeded access by default. Establish a
fail-closed, run-owned sequence for role/bootstrap, service Flyway, current
object grants, publications, negative authorization checks and startup.
Retire obsolete historical migration tests in favor of fresh-install and
end-to-end operational contract tests. Standardize on **five fixed Matching
owners / 400 Order Books per owner**, with the source-backed Unified Market
Data service as the single Market Data implementation. Retire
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
9. As a Persistence developer, I want only the active Matching Event projections
   and consumer state created, so that retired projection tables never exist.
10. As a Query developer, I want the current read-model types, indexes and
    checkpoints installed directly, so that rebuild behavior is testable on a
    fresh database.
11. As a QuickFIX developer, I want the final FIX session identity and durable
    delivery schema on first installation, so that restart and replay preserve
    the current FIX contract.
12. As a Unified Market Data developer, I want the active source-backed Book,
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
18. As a Local operator, I want only Unified Market Data, without the retired
    second Kafka topic or legacy services.
19. As a security reviewer, I want actual Local TLS/mTLS, credentials,
    network and workload security enforced.

## Historical Current State Inventory (read-only findings at design baseline)

### Database ownership and migration inventory

| Owner / current Flyway schema | Tracked SQL | Highest version | Tables created by current SQL, excluding those subsequently dropped |
| --- | ---: | --- | --- |
| `risk-service` / `risk_service` | 12 | V16 | `outbox`, `admission_journal`, `cdc_delivery_observation`, `cdc_delivery_lag`, `local_resilience_marker` |
| `account-service` / `account_service` | 13 | V13 | `account_limits`, `account_positions`, `account_reservations`, `reservation_request_locks`, `outbox`, `inbox`, `consumer_quarantines`, `matching_event_inbox`, `matching_event_consumer_progress`, `matching_event_consumer_quarantines` |
| `persistence` / `persistence` | 4 | V4 | `matching_event_inbox`, `trades`, `order_fills`, `matching_order_projections`, `matching_consumer_progress`, `matching_consumer_quarantines` |
| `query-service` / `query_service` | 3 | V3 | `projection_inbox`, `projection_checkpoint`, `order_read_model`, `execution_read_model`, `account_summary_read_model`, `active_market_reference` |
| `quickfix-gateway` / `quickfix_gateway` | 5 | V5 | `matching_event_inbox`, `fix_delivery_intents`, `matching_consumer_progress`, `matching_consumer_quarantines`, `sessions`, `messages`, `event_log`, `messages_log`, `gateway_operation_audit` |
| `market-data-projection` / `market_data_projection` | 6 | V6 | Six legacy Projection/CDC tables plus five `unified_*` tables |
| `marketdata-streamer` / `marketdata_streamer` | 2 | V2 | `accepted_market_data_snapshot`, `snapshot_identity_fingerprint` |

These are **SQL-declared objects**, not a live PostgreSQL catalog diff.
Source: `services/*/src/main/resources/db/migration/*/V*.sql`.

The shared Flyway Gradle plugin sets `baselineOnMigrate=false`, defaults to
`cleanDisabled=true`, and gives each owner its own history schema:
`build-logic/src/main/kotlin/com/simplematch/gradle/SimpleMatchFlywayServicePlugin.kt`.
The service inventory and test expectations are in
`scripts/lib/flyway-services.sh`,
`tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/FlywayInventoryTest.java`,
and the `PostgresContracts` fixture. Six non-Streamer Flyway Jobs in
`deploy/k8s/base/flyway-jobs.yaml` reference one
`simplematch-flyway-secrets` DSN. Their actual privilege separation is not
established by a distinct Kubernetes Secret name.

The Local Kubernetes bootstrap in `RiskCommandDeployment.java` generates a
single privileged `simplematch` DSN for Flyway, Account, Persistence, Query,
QuickFIX, and Unified Market Data, and a separate Risk runtime DSN in its
**uncommitted** #271 implementation. The two critical Kafka Connect credentials
are currently sourced from `simplematch-postgres-secrets`, which is also the
PostgreSQL bootstrap account. The connectors use
`publication.autocreate.mode=filtered`, the `pgoutput` plugin, and distinct
Risk/Account publications and replication slots.

### Market Data scope and shared-source collision

Accepted ADR-0015 retires the **Local** Projection/Streamer and the second
Market Data CDC pipeline, while preserving the Standard profile. The Local
`unified-market-data` Deployment still uses the
`simplematch/market-data-projection` image, the
`market-data-projection-secrets` DSN, and the
`market_data_projection` schema's V6 `unified_*` tables.
Legacy and Unified implementations therefore currently share a migration
location and some classes. Deleting legacy tables from their common V1 would
break non-Local consumers/tests unless the baseline ownership is separated or
that wider scope is explicitly authorized. **The owner authorized global
retirement of the second topology and legacy Market Data architecture on
2026-11-30.** The final design separates Unified Market Data into the sole
active `unified_market_data` owner/schema and migrator; legacy service
modules/schemas are removed from the final target, not retained for
Staging/Production compatibility. Existing non-Local callers and tests must
first be inventoried and moved to the new implementation.

### Standard topology and environment coupling

There are **two topology profiles but three deployment environments** in the
current source. `STANDARD_15_150` means fifteen fixed Matching partitions,
up to 150 books each; `LOCAL_5_400` means five partitions, up to 400 books
each. The base Matching StatefulSet specifies 15 replicas and Standard;
the Local overlay overrides them to five. Both Staging and Production apply
the fifteen-owner/high-capacity patches and include legacy
`market-data-projection` and `marketdata-streamer` images, Services and
the old `marketdata.events` topology.

The coupling extends beyond YAML: the C++ `MatchingTopologyProfile` enum,
Matching replay/artifact validation, Risk/Account/Query/Persistence/QuickFIX
clients, Market Reference generation and its approved artifacts, Kafka
Observer tools and many tests consume profile-dependent partition invariants.
The final source contract will have a **single fixed five-partition topology**;
rename/remove redundant profile selection paths only after proving the
consumer and artifact/stream identity semantics. Do not infer that
hard-coded 15 may be replaced without cross-service source impact review.

### Risk CDC contract

ADR-0016 and committed V16 add a first-observation SHA-256 fingerprint, with
topic/partition/source validation, durable-before-ACK and fail-closed replay.
Untracked ADR-0017 and V17 WIP additionally introduce a restricted
`risk_service_runtime` role to prevent Outbox UPDATE/DELETE/TRUNCATE **before**
the first CDC observation. The current V17 mixes cluster-wide role creation
with table grants; the Local password provisioner runs after Flyway V17.
The new design must retain both *behavioral guarantees*, but not the
V15→V16→V17 historical upgrade sequence.

The currently committed Risk tests deliberately target V1 and V15 in
`RiskServiceFlywayMigrationTest` and
`JdbcCdcDeliveryProgressStoreTest`; WIP adds V17 authorization and runtime
tests. These are migration-history tests to replace with fresh-install contract
tests where no longer relevant. They must not simply be deleted without
allocating the required positive and negative regression coverage.

### Evidence and ownership limitations

This inventory read source and configuration; **no PostgreSQL, Kafka, or
Kubernetes deployment has been executed in this design phase**. An observed
configuration is not evidence that its role privileges are correctly enforced.
At this 2026-11-30 design baseline, `#272` and `#271` were open; their scope
must be reconciled with the new baseline design rather than silently declaring them complete.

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
Change connector configuration to
`publication.autocreate.mode=disabled` only once independent publication
creation and real Debezium capture have passed. Retain exact approved
publication/slot names and existing journal/offset guarantees. The connector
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
4. Apply and verify owner-scoped grants/default privileges; create the Risk and
   Account publications under the approved database DDL authority.
5. Verify negative DDL/DML permission probes using real runtime/CDC logins;
   require Risk Outbox INSERT success and UPDATE/DELETE/TRUNCATE denial before
   a CDC observation. Require schema-history non-access and no escalatable role.
6. Start Debezium Connect and register critical connectors only after
   publications/roles pass; verify WAL capture, replay, original publication and
   slot identity. Start business workloads only after their own schema and
   credential gates succeed.
7. Standardize topology and Unified Market Data across active shared source,
   test fixtures and the rendered Local overlay. Retain Local security and
   resource controls.
8. Run targeted contract tests, `verifyPostgres`, `verifyCdc`, static
   analysis and finally source-aligned Local `verifyAll` with run-owned cleanup.

Password provisioning must not put plaintext or credential-equivalent material
in versioned SQL, process argv, client logs, PostgreSQL statement/error/audit
logs, or publicly shared receipts. The existing `ALTER ROLE ... PASSWORD`
script explicitly warns about server-side SQL logging and **is not sufficient
evidence** that the new standard is met. Choose and test an operationally safe
credential provisioning method before its implementation ticket can pass.

### Failed initialization and recovery

Unknown existing role/owner/membership, incorrect grants, missing publication,
bad migration history, incorrect target schema, and a partially applied
bootstrap all **fail closed**: do not start writers/Connect; report only
redacted evidence; re-run audited idempotent operations only on the exact
run-owned environment. A failed Flyway migration is not repaired by
automatically running `flyway repair` or changing `baselineOnMigrate`.
No Kafka offset/slot/PVC resets or restoration of unrelated resources.

## Migration Consolidation Proposal

| Service | Fresh-schema candidate | Retire historical operations and retain critical behavior |
| --- | --- | --- |
| Risk | One V1 creating current Outbox, admission journal, CDC lag and first observation (SHA-256 + immutability); place Local diagnostic marker only where legitimately needed | Eliminate V8 timestamp backfill, V15→V16 data copy and V17 cluster-role creation from service SQL; preserve live duplicate/first observation semantics and restricted write grants |
| Account | One V1 with canonical UUIDs, venue/trading-day and final reservation/outcome constraints; keep Outbox and critical consumer durability tables | Remove transitional identity casts, Outbox timestamp backfill, old reason/check revisions and unused column transitions |
| Persistence | One V1 with `trades`, `order_fills`, `matching_order_projections`, Event inbox/progress/quarantine | Never create and drop the obsolete `orders`, `executions`, `inbox` tables |
| Query | One V1 with final read models, inbox/checkpoints and active reference constraints | Fold V2/V3 ALTER operations into CREATE definitions, preserve rebuild and mixed-source identities |
| QuickFIX Gateway | One V1 with durable FIX session/delivery/audit schemas, current ID sizes and business checks | Avoid original narrow FIX OrderID + later widen; retain restart and replay semantics |
| Unified Market Data | One current-schema V1 under its **own** `unified_market_data` schema and Flyway owner, with generation, five exact-partition progress records, source inbox, Book and latest snapshots | Create final tables directly from empty; preserve gRPC and source-based replay guarantees, not old Projection rows |
| Legacy Market Data Projection | **Retired**: no final schema or Flyway owner | Remove retired projection/CDC/Redis fields and obsolete tests from active shared source and Local configuration |
| Market Data Streamer | **Retired**: no final schema or Flyway owner | Remove streamer, snapshot-identity store and stale Connect/topic/slot references from active shared source and Local manifests |

V1 is a *preferred initial migration*, not a requirement that every owner must
have exactly one file. No historical-data preservation/backfill is required.
The retired legacy schemas are not migrated or upgraded: their source and
deployment callers are removed, and the active Unified service uses one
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
  source offsets/inbox, read models, FIX continuity or Unified Market Data
  history invariants relevant to the current owner.
- For CDC, use real `pgoutput`, pre-created named publication, exact slot,
  restricted Debezium login, Kafka, normal and failure-path capture. Test that
  connector startup fails when publication/privileges are missing and does not
  grant itself schema or table ownership.
- Render and statically validate Local with five Matching partitions and
  only Unified Market Data, including required Local TLS/mTLS, Secret,
  NetworkPolicy, scheduling and publication-security policies. External
  template checks are not current acceptance criteria.
- Existing schema contract, Plan/EXPLAIN, Kubernetes manifest, real CDC,
  recovery and Local `verifyAll` tests remain the verification owners for
  **current behavior**. Tests exclusively demonstrating superseded upgrade
  paths can be retired only after replacement responsibilities are identified.
- No test, deployment, resource cleanup or expensive Gate was executed during
  the original design inventory. T01/T02 subsequently added real PostgreSQL
  contract tests; complete Local `verifyAll` remains **UNVERIFIED**.

## Risks and Open Architecture Decisions

1. **Scope transition:** the 2026-12-02 owner amendment supersedes the
   all-overlay configuration target. Keep one five-owner/UMD shared-source
   architecture, retire obsolete Local callers, and maintain current-contract
   verification owners as the implementation changes.
2. **Unified Market Data identity:** a distinct runtime Pod currently reuses
   a Projection image/schema. Give it a dedicated schema and migration owner;
   decide whether a dedicated service module is needed based on the benefit
   of removing legacy runtime branches (prefer one deep service module).
3. **Privileged bootstrap:** cluster-wide roles, schema ownership, replication
   privileges, publication creation and no-secret-logging need explicit role
   probes and careful cleanup ownership.
4. **Shared worktree:** at baseline, 196 tracked WIP, 140 untracked, index
   empty; all candidate documentation and future SQL must be staged by exact
   owner/hunk and never overwrite another contributor's work.
   A read-only `git worktree list` observed a second quality-review worktree
   of **unknown ownership**, initially detached and subsequently pointing at
   a separate quality-review branch. No worktree was created, deleted or
   altered by the successful actions in this design session.
   Re-inventory active worktrees and owner intent before any implementation.
5. **History reset:** reusing V1 on a database with existing Flyway history
   causes validation/checksum conflicts; use only an independently owned,
   provably empty disposable generation, never disable validation or clean a
   shared database.
6. **DML grants:** SQL string inspection is insufficient to infer rights
   (owner bypass, role membership, `PUBLIC`, default privileges, functions,
   identity sequences). Verify effective permission by actual sessions.
7. **Unverified scale:** full-payload SHA-256 reconciliation costs, SIGKILL,
   Kafka/Connect reassignment, and full Local Gate 4/5/6 still require
   independent evidence.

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

## Implementation Ticket Plan — owner-approved direction

These are independent acceptance slices, approved in direction by the owner
and published under [GitHub specification #273](https://github.com/WenHsuanYu/SimpleMatch/issues/273).
GitHub native **blocked-by** relations are the executable source of truth.
As amended on 2026-12-02, #277 implements final Risk V1/grants, #271
independently accepts that evidence, and #285 consumes it. #272 and #275
are closed. Do not duplicate implementation or automatically close #271.

| ID | GitHub | Ticket / directly verifiable delivery | Blocked by |
| --- | --- | --- | --- |
| T01 | [#274](https://github.com/WenHsuanYu/SimpleMatch/issues/274) | Fresh PostgreSQL bootstrap with distinct migrator, runtime and CDC credentials; unauthorized role/membership DDL negative tests | None |
| T02 | [#275](https://github.com/WenHsuanYu/SimpleMatch/issues/275) | Per-owner Flyway + post-migration grants, isolated history, runtime catalog and actual permission test harness | T01 |
| T03 | [#276](https://github.com/WenHsuanYu/SimpleMatch/issues/276) | Dedicated named Risk/Account publications and minimal Debezium capture credentials; full pgoutput/Kafka probe | T02 |
| T04 | [#277](https://github.com/WenHsuanYu/SimpleMatch/issues/277) | Risk fresh V1 and actual grants; #271 independently accepts its evidence; preserve #272 | T02, T03 |
| T05 | [#278](https://github.com/WenHsuanYu/SimpleMatch/issues/278) | Account current-schema V1 and durable Outbox/Matching reservation consumer verification | T02, T03 |
| T06 | [#279](https://github.com/WenHsuanYu/SimpleMatch/issues/279) | Persistence current-schema V1 and replay/offset/transaction verification | T02 |
| T07 | [#280](https://github.com/WenHsuanYu/SimpleMatch/issues/280) | Query current-schema V1 and read-model/rebuild/index verification | T02 |
| T08 | [#281](https://github.com/WenHsuanYu/SimpleMatch/issues/281) | QuickFIX Gateway current-schema V1 and durable FIX identity/session audit verification | T02 |
| T09 | [#282](https://github.com/WenHsuanYu/SimpleMatch/issues/282) | Unified Market Data as an independent schema/owner with source-backed V1 and gRPC/replay verification | T02 |
| T10 | [#283](https://github.com/WenHsuanYu/SimpleMatch/issues/283) | Consolidate Matching into one fixed five-partition topology across C++, Java, events, artifacts and Kafka | T09 |
| T11 | [#284](https://github.com/WenHsuanYu/SimpleMatch/issues/284) | Retire legacy Projection/Streamer, second-topic/CDC, Flyway owners and active shared-source/Local callers | T09, T10 |
| T12 | [#285](https://github.com/WenHsuanYu/SimpleMatch/issues/285) | Local manifest alignment, fresh bootstrap, grants, negative startup gates and security assertions | T03, T04–T11, #271 |
| T13 | [#286](https://github.com/WenHsuanYu/SimpleMatch/issues/286) | Final Local delivery audit reusing exact-source Gate 4/5/6 receipts | T12, #269 |

**Current Local-only acceptance boundary:** T11/T12 retain the one shared
application architecture, Local startup and negative authorization evidence.
`manifestCheck` retains strict Local validation; external profile renders are
rejected. Existing aggregate service test owners remain required until T09–T12
replace their current-contract coverage. Do not skip them to obtain a PASS.
#267 follows #285, then #268 and #269; #286 audits their matching evidence
without requiring a duplicate identical workload.

T01/T02 source milestones have been committed (`4d7a1ecf`, `d5b9cab6` and
`030137a2` for follow-up ACL guards). Their issue acceptance and downstream
integration remain independently governed; these commits do not certify T03–T13
or complete Local verification. T02's V1 files are fixture migrations under
`tools/postgresql-migration/src/test/resources/pg275/`, not business schemas.
Issue-state check (2026-12-02): [#274](https://github.com/WenHsuanYu/SimpleMatch/issues/274),
[#275](https://github.com/WenHsuanYu/SimpleMatch/issues/275), and
[#272](https://github.com/WenHsuanYu/SimpleMatch/issues/272) are CLOSED;
[#271](https://github.com/WenHsuanYu/SimpleMatch/issues/271),
[#276](https://github.com/WenHsuanYu/SimpleMatch/issues/276), and
[#277](https://github.com/WenHsuanYu/SimpleMatch/issues/277) remain OPEN.
The two closed Issue bodies still have unchecked AC boxes, but their acceptance
comments contain independent, scope-limited evidence: #274 documents a source-identical
PostgreSQL 18.4 bootstrap run (**32/32 integration PASS**, Standards/Spec P0/P1=0),
while #272 documents isolated source-aligned V16 first-observation/Risk CDC
acceptance, 235/235 Risk and 5/5 CDC tests, plus a separate dirty-worktree
`verifyCdc` supplemental run (**8/8** CDC tests) with its own provenance limits.
Those scoped acceptances do **not** prove #271's fresh-schema authorization, T03–T13,
production transport or a clean-source complete Local `verifyAll`.

### Per-ticket acceptance boundaries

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
- **T04** — Implement final Risk V1 and grants for independent #271
  acceptance while preserving closed #272's first-observation guarantee.
  Create the Risk current-state schema from empty without V8/V16
  historical data backfills or cluster-role DDL. With the actual restricted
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
- **T06** — Install only the current Persistence projection/event tables.
  Run actual Matching Event consumer replay and conflict tests, including
  checkpoint and projection commit atomicity. Confirm `orders`,
  `executions` and obsolete `inbox` never exist in the new schema.
- **T07** — Install final Query read models and required indexes from empty.
  Run projection replay, reference-fact constraint, invalid-data SQLSTATE,
  query-plan and authorized rebuild tests. Prove the runtime cannot perform
  owner DDL or modify another service schema.
- **T08** — Install final durable FIX delivery, session/log and audit tables
  without narrow-to-wide ID conversions. Verify actual FIX session identity,
  committed-next and replay behavior, live JDBC insertion and least-privilege
  login; retire obsolete upgrade tests, retaining final-schema ID range checks.
- **T09** — Initialize the source-backed Unified Market Data tables as the
  sole owner of a dedicated `unified_market_data` schema/Gradle Flyway
  service and preferably a dedicated Java service module.
  Prove five physical partition offsets, replay idempotency, PostgreSQL
  source/instrument history atomicity, latest Snapshot bootstrap and bounded
  gRPC delivery; no dependency on the old Projection schema or publication
  Outbox. Preserve source completeness and consumer ACK contract. Ordinary
  restart preserves committed state. Operator-controlled rebuild must prove
  complete retained source, quiesce the writer, close old streams, fence the
  new generation atomically and reconnect to rebuilt latest; incomplete
  history fails closed. No historical Projection data migration.
  The Local-only operational interface and test obligations are clarified in
  [UMD-06](local-unified-market-data-spec.md#2-acceptance-criteria-and-independent-oracles).
  T09 owns a documented callable offline entry and restricted integration proof;
  T12 and Local recovery gates own deployed process exclusion and restart proof.
  No separate production maintenance controller, production-sized retained-history
  benchmark or maintenance SLA is required for T09.
- **T10** — Consolidate the Matching topology onto five fixed partitions
  with up to 400 books per owner, retaining event and replay authority.
  Update native C++ ownership/partition checks, Java consumers, Market
  Reference generation, Kafka topic profiles, observation tools and tests
  as coherent verified slices; preserve EventID/Offset/business semantics.
  No unused second profile remains.
- **T11** — Remove legacy Projection/Streamer services, schemas/Flyway
  owners, CDC publication/slot/Connect group, second topic, and active
  shared-source/Local deployment/test callers. Render Unified Market Data
  for Local with its required security; external templates are deferred. Retire
  old tests only after current-behavior verification ownership is mapped.
- **T12** — A new Local run installs PostgreSQL, identities, schemas, grants
  and publications in a declared dependency order. Inject missing/mismatched
  credentials, role membership, publication, SQL migration failure and
  privilege regression; assert downstream Kafka Connect and service workload
  startup fails closed. Read Kubernetes Secret references without exposing
  contents; no shared database, slot or PVC is modified. Render Local to
  verify one fixed topology, one Market Data implementation and its required
  TLS, credential and network security.
  Owner decision (2026-12-03): migrate the retained Spring JDBC applications
  to Spring Boot's native DataSource auto-configuration and pool properties
  within T12. Prefer standard connection properties where the Local Secret
  and bootstrap contracts can be changed together; retain a connection-details
  adapter only where a current consumer actually needs the canonical DSN.
  No historical database or old configuration compatibility layer is required.
  Verify actual restricted logins, schema identity, TLS, configuration
  precedence, transaction/ACK ordering and fail-closed startup before
  removing the custom factories. Flyway remains independently provisioned.
  The Unified application framework choice is still under discussion;
  preserve its physical session ownership and source transaction invariants
  regardless of framework lifecycle.
- **T13** — Pin one exact source revision and environment, run all currently
  required focused and broad suites, `verifyPostgres`, `verifyCdc`,
  staticAnalysis and `verifyAll`. Record proof of source/build/manifest
  provenance, complete run-owned resource cleanup, live OOM/MemoryPressure
  measurements and independently signed Standards/Spec findings. A partial
  or failed run remains NOT PASS; close no external Issue without owner
  authorization. Reuse exact-source/run receipts from #267/#268/#269 where
  they satisfy these requirements.

Within each implementation ticket: RED→GREEN→REFACTOR, static/source checks,
independent Standards and Spec review; do not commit/push, open PR or modify
canonical resources without distinct authorization. Stage/commit boundaries
must respect the shared `master` WIP.

## Local-only proportional acceptance amendment (2026-12-05)

This amendment to [#273](https://github.com/WenHsuanYu/SimpleMatch/issues/273)
supersedes **only** earlier requirements for duplicate end-to-end proof,
incidental query-plan shapes, redundant audit machinery and production-scale
maintenance demonstrations. It does not waive any current code or CI gate,
business invariant, authorization boundary, source-identity requirement or
run-owned cleanup obligation. Existing unchecked tickets remain OPEN until
their actual requirements pass with source-aligned evidence.

The authoritative minimum evidence owner is the narrowest seam that can
establish the real behavior:

| Owner | Required proof and permitted reuse |
| --- | --- |
| [#275](https://github.com/WenHsuanYu/SimpleMatch/issues/275) (CLOSED) | Shared real PostgreSQL/Flyway role, history, grants and authenticated SQL positive/negative harness; current service schema changes still require service-specific verification. |
| [#276](https://github.com/WenHsuanYu/SimpleMatch/issues/276) | One restricted PostgreSQL/Debezium/Kafka capture suite proving **both** Risk and Account, named publication/slot continuity and missing-privilege/publication rejection. #277/#278 may cite exact-source results, not omit their own business assertions. |
| [#277](https://github.com/WenHsuanYu/SimpleMatch/issues/277), [#271](https://github.com/WenHsuanYu/SimpleMatch/issues/271), [#278](https://github.com/WenHsuanYu/SimpleMatch/issues/278) | Fresh Risk/Account schemas, pre-observation append-only denial, first-observation conflicts and transaction-before-ACK, reservation and consumer correctness. #271 is an independent authorization verdict, not a second implementation or full Connect deployment. |
| [#279](https://github.com/WenHsuanYu/SimpleMatch/issues/279), [#281](https://github.com/WenHsuanYu/SimpleMatch/issues/281) | Keep focused real JDBC/Kafka consumer progress, atomicity, replay, durable FIX and ownership tests; no duplicated full Local runs. |
| [#280](https://github.com/WenHsuanYu/SimpleMatch/issues/280) | Correct final indexes, constraints, representative queries, replay and rebuild. Review performance-sensitive EXPLAIN when justified, but **do not assert a fixed plan node, estimate or cost** on a fresh fixture. |
| [#282](https://github.com/WenHsuanYu/SimpleMatch/issues/282) | Real five-partition source completeness, EventID/offset conflict and gap rejection, PG commit-before-ACK, latest bootstrap, bounded gRPC and offline operator-confirmed atomic generation rebuild. One bounded representative retained-history workload plus focused negative rollback/retention and slow-client scenarios suffice. No new always-on rebuild controller, additional ledger or hash chain, 30-day replay, strict maintenance SLA or exhaustive fault matrix. The already implemented offline safety/fencing logic is **not** authorized for removal. |
| [#283](https://github.com/WenHsuanYu/SimpleMatch/issues/283), [#284](https://github.com/WenHsuanYu/SimpleMatch/issues/284) | One five-owner source/routing contract and complete retirement of obsolete runtime callers; narrow native/Java/artifact tests, with actual Local rendering owned by #285. |
| [#285](https://github.com/WenHsuanYu/SimpleMatch/issues/285) | One successful disposable Local fresh startup and at least one deployed critical missing-dependency failure; the other credential, publication, role and migration failures may be established at existing authenticated PostgreSQL/CDC seams rather than via one whole cluster per negative case. Retain Local security requirements. |
| [#267](https://github.com/WenHsuanYu/SimpleMatch/issues/267), [#268](https://github.com/WenHsuanYu/SimpleMatch/issues/268) | These independent Local gates retain their **actual selected** five-owner/400-book stress, no-OOM/MemoryPressure observations, public FIX, optional UMD and critical-service failure journeys. No reduced synthetic proxy replaces them. |
| [#269](https://github.com/WenHsuanYu/SimpleMatch/issues/269), [#286](https://github.com/WenHsuanYu/SimpleMatch/issues/286) | One full unfiltered `verifyAll` execution with the clean-source guard, all required suites and exact owned cleanup may satisfy both gate owners **only when the source, inputs, dependencies and assertions truly match**. Link earlier Gate 4/5 measurements; do not rerun an identical certification merely for bookkeeping. |

Written attribution of two independent Standards and Spec reviews, a retro,
existing run IDs/manifests/logs/hashes, clear PASS/FAIL/BLOCKED/UNVERIFIED
verdicts and decisive actual health/cleanup observations are required.
Cryptographic reviewer signatures, a parallel attestation service, additional
independent provenance databases and repeated per-container measurement
campaigns are **not** new Local acceptance requirements. If ownership or
evidence identity cannot be established, report UNVERIFIED/BLOCKED rather
than reuse incompatible evidence. Existing `verifyPostgres`, `verifyCdc`,
`staticAnalysis`, full `verifyAll`, and CI/clean-source rules are unchanged.

This applies to proof selection, not deployment design: Kafka RF/minISR,
Matching Lease/journal/replay, restricted PostgreSQL principals, append-only
Outboxes, required Local TLS/mTLS/NetworkPolicy/Pod controls, actual UMD
source completeness/recovery and exact cleanup remain binding. The original
ticket wording is preserved in GitHub history and superseded **only** where
the linked 2026-12-05 acceptance amendments expressly say so.

Industry rationale: [Kubernetes production versus development requirements](https://kubernetes.io/docs/setup/production-environment/),
[Google SRE on simplicity](https://sre.google/sre-book/simplicity/),
[Google test pyramid](https://testing.googleblog.com/2015/04/just-say-no-to-more-end-to-end-tests.html),
[PostgreSQL EXPLAIN variability](https://www.postgresql.org/docs/18/using-explain.html),
[Kafka external-system offset coordination](https://kafka.apache.org/44/design/design/)
and [gRPC flow control](https://grpc.io/docs/guides/flow-control/).

## Further Notes

This is an approved architecture direction, **not permission to run a
migration or deployment**. It separates
historical non-production schema compatibility, which is deliberately not
required, from future runtime event integrity, which is mandatory. The
documentation, design interview, spec and dependency graph were prepared in
one context before the first implementation slices. The owner approved the ticket
direction and separately expanded scope to single topology. The owning GitHub
specification and all thirteen agent-ready tickets have now been published;
the native blocking edges have been verified. The original #271/#272 open
status is historical; as of 2026-12-01 #271 remains OPEN and #272 is CLOSED.
At the original design baseline these three files were uncommitted; subsequent
source commits implement only the T01/T02 foundation. Full architecture delivery
and Local certification remain independently gated.

## Historical design interview (2026-11-30)

The 2026-12-02 scope amendment supersedes the all-overlay acceptance
language in this historical decision record.

Decisions **approved by the owner on 2026-11-30**:

1. **Unified Market Data database identity:** use a separate
   `unified_market_data` Schema and Flyway ownership for the sole replacement
   (Q1 = yes).
2. **CDC security boundary:** accept PostgreSQL 18's shared-database
   publication/`REPLICATION` visibility limits for disposable Local, with
   separate logins and controlled network/connection boundaries (Q2 = yes).
3. **Ticket plan:** approve the initial 12-ticket direction, with one new
   topology consolidation slice following the subsequently authorized
   global retirement decision (Q3 = yes).
4. **Single architecture:** retire `STANDARD_15_150` and legacy Market Data
   across code and Local/Staging/Production **configurations**, retaining
   independently secured deployment environments. Source-level work is
   authorized in the future; no Staging/Production deployment is authorized.

**Approved scope clarification:** The owner asked
whether `Standard` means Staging or Production, and expressed an explicit
preference for reducing long-term maintenance of this toy portfolio project.
The verified distinction is that `STANDARD_15_150` is a **Matching Topology
Profile**, not a deployment environment; the repository **currently selects
it for both Staging and Production**. `LOCAL_5_400` is a different topology,
selected by the Local overlay. Evidence:
`matching-engine/include/simplematch/matching/config/matching_topology_profile.hpp`,
`deploy/k8s/matching-statefulset.yaml`,
`deploy/k8s/overlays/local/matching-scheduling-patch.yaml`, and
`tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/ManifestSchemaTest.java`.

The previous Local-only constraint in ADR-0015 had preserved Standard-only
Projection/Streamer in other overlays. The owner **explicitly approved**
their project-wide retirement after Q1–Q3, superseding only that
preservation boundary, not ADR-0015's remaining correctness invariants.
Historical ADRs and closed Issues stay discoverable, with a successor
decision recording the changed scope.

No migration SQL, Docker, Kubernetes or database resources were changed during
the original design inventory; subsequent T01/T02 source and isolated tests
do not establish a deployed service-schema or complete-local result.
