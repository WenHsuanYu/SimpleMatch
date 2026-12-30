# Simplify the Local portfolio runtime and unify Market Data

Status: **Accepted**.
Scope: Local 5 Matching owners, with Book counts derived from the approved Artifact. [ADR-0022](0022-environment-topology-and-derived-capacity.md)
owns the single shared application topology. Implementation and deployment
require separate authorization.
This design does not certify implementation or deployment.

Successor specification: [Local Market Data](../plans/local-market-data-service-spec.md).

## Context and decision

SimpleMatch is a portfolio-grade toy trading system. Local verification prioritizes
deterministic C++ Matching, fixed single-writer ownership and Kafka producer fencing, durable Kafka
journals and replay, real FIX admission and receipts, PostgreSQL business-state
correctness, and reproducible failure recovery. The project does not require every
application endpoint to stay available during a single Pod failure. Multiple replicas
remain a valid high-availability design, but are deliberately not the Local baseline
because of workstation resources and the portfolio demonstration goal.

For **Local only**:

- Run one application Pod each for Risk, Account, Trade Ledger, and the
  **separate Market Data** service using Deployment `Recreate`, and two
  Trading Query replicas using `RollingUpdate` (`maxUnavailable: 0`, `maxSurge: 1`).
  *Trade-off:* Trading Query is stateless read/projection traffic where zero-downtime
  rollouts outweigh the modest extra Local memory footprint; the other four apps
  retain single-Pod `Recreate` to keep ownership simple and workstation load low.
  Remove Local application PodDisruptionBudgets for the single-replica apps,
  rather than replacing them with `minAvailable: 0`. Controlled eviction or
  rollout may interrupt single-replica services.
- Keep the existing **single QuickFIX Gateway** and **five fixed Native Matching
  owners**, each with its fixed partition and single-writer semantics under
  [ADR-0023](0023-native-matching-lifecycle-and-kafka-recovery.md).
  Local uses five partitions with its approved day-specific routing artifact; assigned instruments determine Order Book counts.
- Keep the **critical Risk/Account Kafka Connect cluster at two workers** and
  its independent group/connector tasks, offsets, publications, slots and internal
  topics. Keep the three Kafka brokers and RF3/minISR2 guarantees.
- Market Data is the sole Market Data service. No separate Projection,
  Streamer, second publication stream, dedicated Market Data Connect group or
  Redis cache is part of the active application. Trading Query uses PostgreSQL directly.

## Market Data: durable source, best-effort public delivery

`matching.events` remains the authoritative ordered input journal. The separate
Market Data service contains logically distinct Kafka Source Reader, Projection,
PostgreSQL Store and bounded gRPC Broadcaster modules. For **every committed-visible assigned source record**, one PostgreSQL transaction atomically commits its
inbox identity, order-book mutation (if any), latest complete public depth Snapshot,
internal projection generation and exact per-partition source progress.
Even a source record with no visible Snapshot change must be accounted for.
Only **after PostgreSQL commit** may the Kafka source record be ACKed.
Commit-before-ACK crashes replay idempotently. Missing initial checkpoint does
not authorize assuming an arbitrary first offset: establish the retained complete
initial-book/session boundary and expected next offset. Conflicting source
identity, missing visible records or insufficient retained history fail closed **for
Market Data only**. Aborted transactions and control records may leave physical offset holes; they are not missing visible business records.

During healthy operation, each newly committed visible update causes an immediate
**attempt** to publish its complete protobuf Snapshot (best five levels with
shares and order counts, plus full-depth shares and counts per side) to eligible
gRPC subscriptions. There is no periodic coalescer, Delta, second Kafka topic,
publication Outbox, Kafka transaction, admission dependency or unbounded queue.
An attempted gRPC write is **not** an exactly-once or every-version client
receipt guarantee. Slow or failed subscribers are isolated by bounded queues;
known failures terminate/refresh affected streams. A new subscription must
bootstrap the latest PostgreSQL-committed complete state and race-safely join
newer live updates, without silently missing the **latest** version.

Instrument Sequence is monotone within a projection history and active stream.
An ordinary Pod restart retains Book/latest/progress/generation. If the
retained authoritative source cannot establish complete recovery, remain
unavailable. Same-session destructive offline rebuild is not required or
authorized as a Local recovery operation; a fresh isolated generation requires
separate authorization. The public `proto/marketdata_runtime_v1.proto` is
unchanged. Each new subscription is a version-watermark boundary; numeric sequences cannot be compared across changed projection histories, including a fresh isolated generation. `trading_session_id` is not generation ID.

Local Market Data requires **complete, source-backed PostgreSQL projection**
and **best-effort gRPC visibility**. It does not authorize skipping source Matching records.

## Critical failure policy and boundaries

Single-Pod Risk/Account/Trade Ledger failures can pause admission. The Gateway
must fail closed using its existing authoritative readiness/lag and operator
state machine; `CLOSED` or `PAUSED` never automatically reopens after Pod
recovery. Critical inbox/progress/business outcomes and downstream Kafka ACK
after durable business commit stay correct across restart and replay; FIX
execution/delivery identities and effects must not be lost or duplicated.
Tests must distinguish **optional Market Data pressure** (real public FIX
business continuity with OPEN/eligible admission through baseline, pressure,
protection and recovery) from a **critical-Pod outage** (conservative admission
then replay/convergence and safe operator-mediated reopen).

Preserve Matching terminal failure controls, native lifecycle and Kafka fencing
under ADR-0023, dual SPSC Rings, deterministic replay,
atomic Kafka publication, fixed ownership, Kafka RF/minISR, critical CDC,
QuickFIX, Trade Ledger, R18/R19 and existing CI. Market Data remains
noncritical to trading admission.

## Local resource acceptance

Container Requests/Limits remain deployment configuration. The actual
approved five-owner workload, functional and recovery tests must complete.
Mandatory memory estimates, cgroup/RSS/OOM history and JVM measurements are
not acceptance prerequisites. Follow the
[Local lifecycle and L0–L3 acceptance policy](../verification/local-production-like-certification.md);
preserve business-specific fault identity, safety and exact owned cleanup.
Staging/Production deployment requires separate authorization.

## Alternatives and consequences

Retaining two-replica applications/isolated CDC offers higher availability
and a complete second Kafka publication stream at higher local resource and
verification cost. Separate Projection/Streamer with PostgreSQL notification
requires an additional durable reconcile/handoff protocol. Combining Market
Data with Trading Query couples its lifecycle, read-model authority and R18 outage
tests. Redis cache/repair adds a removable optional dependency. The selected
single separate Market Data service minimizes noncritical coordination at the
explicit cost of interrupted gRPC availability and no every-intermediate-
version delivery guarantee.

## Acceptance and activation

The successor specification, source-aligned tests and owning Issues establish
implementation and deployment acceptance. Use fresh, isolated, run-owned Local
generations and versioned Flyway; never automatically dual-publish, delete
critical slots/volumes, reset offsets or touch the canonical cluster/registry.
