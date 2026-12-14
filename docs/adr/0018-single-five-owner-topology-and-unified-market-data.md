# ADR-0018: One five-owner Matching topology and one Unified Market Data service

Status: **accepted design decision (2026-11-30), scope amended 2026-12-02;
partial implementation, not certified**. PostgreSQL foundation T01/T02
source has been committed separately; that does not implement this decision.
Scope: Shared application source and tests, **Local-only** configuration,
deployment and acceptance. Staging/Production-specific work is deferred.
Successor specification:
[PostgreSQL and Flyway Baseline Consolidation](../plans/postgresql-flyway-baseline-consolidation-spec.md).

## Context

SimpleMatch is a portfolio-oriented project with no production data or
historical schema upgrade contract. It currently maintains both
`LOCAL_5_400` (five Matching partitions, 400 Order Books per owner) and
`STANDARD_15_150` (fifteen Matching partitions, 150 Order Books per owner).
The Standard profile currently appears in Staging/Production deployment
configuration and is not itself a deployment environment.

ADR-0015 accepted a Local-only Unified Market Data successor, but explicitly
left Standard's legacy Projection/Streamer, second `marketdata.events`
publication and related migrations untouched. That scope split now produces
two Market Data architectures to understand, run and verify without an
independent portfolio requirement to retain both.

## Decision

Maintain **one** target business topology throughout the project: five fixed
Matching Owners, each permitted up to 400 Order Books, with the established
single-writer, Lease fencing, partition journal and deterministic replay
contracts. Use the **source-backed Unified Market Data** service as the sole
Market Data runtime. Give Unified Market Data its own PostgreSQL
`unified_market_data` schema, Flyway migration owner and operational identity.

Retire the `STANDARD_15_150` code/config/test selection path, legacy Market
Data Projection and Streamer, retired CDC publication/slot/Connect topology,
old second Kafka topic and historic service schemas **from the final
application architecture**. The shared Kotlin/Java/C++ source and Local
Kubernetes overlay must reflect this one architecture after implementation.
Fresh run-owned databases are the installation target; no historical business
data migration, old Flyway checksum compatibility or dual-running is required.

`Local` is the sole current acceptance environment. Staging/Production
templates are deferred historical configuration inputs, not executable
alternatives or acceptance targets; do not keep obsolete application modules
to support them. Preserve current Local TLS/mTLS, Secret, NetworkPolicy,
scheduling, resource and operational requirements. Do not deploy externally
or weaken existing security settings.

The five-partition profile may be represented by one immutable configuration
or a single canonical code constant. Avoid keeping a pointless two-value
profile abstraction or legacy selector just for compatibility. Preserve
existing wire contracts, artifact identity, event routing and replay
invariants, unless an explicitly reviewed current-requirement change demands
otherwise.

## Invariants retained

- Fixed partition ownership; deterministic Matching replay and Lease
  fail-closed authority; dual SPSC and single writer.
- Matching journal's Kafka acknowledgement/commit contract; critical downstream
  PostgreSQL **commit before Kafka ACK**.
- Critical Risk/Account Outbox and Debezium capture with durable, idempotent
  replay and safe admission/QuickFIX continuity.
- Unified Market Data contiguous source offsets, exact event identity,
  committed PostgreSQL projection generation, snapshot bootstrap,
  bounded gRPC fan-out and fail-closed reconstruction.
- Separate consumer failure domains and no new mandatory Market Data
  dependency for trading admission.

## Alternatives and trade-offs

Keeping Standard and its old Projection/Streamer would preserve a topology
variation and potential future scalability comparison, but incurs duplicated
runtime modules, database ownership, Kafka topics, tests, operational
contracts and manifest logic. Since the project has never entered production,
that compatibility has no present customer value. Selecting one topology
trades away a ready-to-use fifteen-partition demonstration; throughput scaling
can be studied separately without carrying a duplicate Market Data design.

Cross-service compile, replay, image and
manifest-contract tests must identify every old profile/legacy caller before
removal; broad source refactors should be decomposed into verifiable slices.

## Relationship to earlier decisions and verification

This ADR **supersedes ADR-0015 where it preserved Standard/legacy Market
Data as an alternative application architecture**. The 2026-12-02 owner
amendment supersedes the earlier all-overlay configuration acceptance scope.
ADR-0015's other Local correctness rules remain applicable. Its 2026-12-09
owner amendment retires mandatory memory measurements and generic
infrastructure identity inventories, while preserving actual workload
completion and business-specific fault identities. ADR-0013 and the
old Market Data CDC tickets remain historical records, **not** evidence that
the final Unified design already passes.

Implementation is not authorized merely by this ADR. No Staging/Production
deployment, registry push, shared database modification, slot/offset reset
or canonical cluster operation is authorized. Final live acceptance requires
current-source disposable Local verification, including the full
`./gradlew verifyAll` gate and native run-specific cleanup evidence.
