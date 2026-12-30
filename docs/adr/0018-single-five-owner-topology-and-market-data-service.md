# ADR-0018: One five-owner Matching topology and one Market Data Service

Status: Accepted for the remaining Market Data, correctness and security decisions.
The topology and capacity decisions are superseded by [ADR-0022](0022-environment-topology-and-derived-capacity.md).
The original topology/capacity decisions below are historical provenance, not active requirements.
[ADR-0023](0023-native-matching-lifecycle-and-kafka-recovery.md) supersedes
the historical Matching Lease fencing requirement.
Local remains the sole live acceptance environment; external deployment remains unauthorized.
Successor specification:
[PostgreSQL and Flyway Baseline Consolidation](../plans/postgresql-flyway-baseline-consolidation-spec.md).

## Context

SimpleMatch has no production-data or historical schema-upgrade obligation. One business topology and one Market Data runtime avoid duplicate source, configuration, migration and test responsibilities.

## Original decision (topology/capacity superseded)

Maintain **one** target business topology throughout the project: five fixed
Matching Owners, each permitted up to 400 Order Books, with the established
single-writer, Lease fencing, partition journal and deterministic replay
contracts. Use the **source-backed Market Data** service as the sole
Market Data runtime. Give Market Data its own PostgreSQL
`market_data` schema, Flyway migration owner and operational identity.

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

- Fixed partition ownership; deterministic Matching replay, native lifecycle,
  Kafka producer fencing and terminal fail-closed controls; dual SPSC and single writer.
- Matching journal's Kafka acknowledgement/commit contract; critical downstream
  PostgreSQL **commit before Kafka ACK**.
- Critical Risk/Account Outbox and Debezium capture with durable, idempotent
  replay and safe admission/QuickFIX continuity.
- Market Data complete committed visible source history, exact event identity, committed PostgreSQL projection generation, snapshot bootstrap, bounded gRPC fan-out and fail-closed ordinary recovery.
- Separate consumer failure domains and no new mandatory Market Data
  dependency for trading admission.

## Original alternatives and trade-offs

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

## Verification and scope

[ADR-0015](0015-local-portfolio-runtime-and-market-data-service.md) retains its
applicable Local correctness rules. Follow the
[Local L0–L3 acceptance policy](../verification/local-production-like-certification.md#spec-level-acceptance-policy)
for actual representative workload, recovery, security and owned cleanup.
Implementation and deployment require separate authorization; never operate
canonical or shared resources, push registry images or reset shared slots/offsets.
