# Simplify the Local portfolio runtime and unify Market Data

Status: **Accepted**.
Scope: Local 5 Matching owners / up to 400 books per owner. [ADR-0018](0018-single-five-owner-topology-and-unified-market-data.md)
owns the single shared application topology. Implementation and deployment
require separate authorization.
The #341 target retires the offline rebuild interface and its exclusive
verification; ordinary committed-generation recovery remains required.
This design does not certify implementation or deployment.

Successor specification: [Local Unified Market Data](../plans/local-unified-market-data-spec.md).

## Context and decision

SimpleMatch is a portfolio-grade toy trading system. Local verification prioritizes
deterministic C++ Matching, single-writer ownership and Lease fencing, durable Kafka
journals and replay, real FIX admission and receipts, PostgreSQL business-state
correctness, and reproducible failure recovery. The project does not require every
application endpoint to stay available during a single Pod failure. Multiple replicas
remain a valid high-availability design, but are deliberately not the Local baseline
because of workstation resources and the portfolio demonstration goal.

For **Local only**:

- Run one application Pod each for Query, Risk, Account and Persistence, and one
  **separate Unified Market Data** service Pod. Use Deployment `Recreate` for
  these five applications. Remove their Local application PodDisruptionBudgets,
  rather than replacing them with `minAvailable: 0`. Controlled eviction or
  rollout may interrupt service.
- Keep the existing **single QuickFIX Gateway** and **five fixed Native Matching
  owners**, each with its fixed partition, Lease/PVC and single-writer semantics.
  Local uses five partitions, up to 400 Order Books per owner, with its approved day-specific routing artifact.
- Keep the **critical Risk/Account Kafka Connect cluster at two workers** and
  its independent group/connector tasks, offsets, publications, slots and internal
  topics. Keep the three Kafka brokers and RF3/minISR2 guarantees.
- Unified Market Data is the sole Market Data service. No separate Projection,
  Streamer, second publication stream, dedicated Market Data Connect group or
  Redis cache is part of the active application. Query uses PostgreSQL directly.

## Unified Market Data: durable source, best-effort public delivery

`matching.events` remains the authoritative ordered input journal. The separate
Unified service contains logically distinct Kafka Source Reader, Projection,
PostgreSQL Store and bounded gRPC Broadcaster modules. For **every committed-visible assigned source record**, one PostgreSQL transaction atomically commits its
inbox identity, order-book mutation (if any), latest complete five-level Snapshot,
internal projection generation and exact per-partition source progress.
Even a source record with no visible Snapshot change must be accounted for.
Only **after PostgreSQL commit** may the Kafka source record be ACKed.
Commit-before-ACK crashes replay idempotently. Missing initial checkpoint does
not authorize assuming an arbitrary first offset: establish the retained complete
initial-book/session boundary and expected next offset. Conflicting source
identity, missing visible records or insufficient retained history fail closed **for
Market Data only**. Aborted transactions and control records may leave physical offset holes; they are not missing visible business records.

During healthy operation, each newly committed visible update causes an immediate
**attempt** to publish its complete five-level protobuf Snapshot to eligible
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

Single-Pod Risk/Account/Persistence failures can pause admission. The Gateway
must fail closed using its existing authoritative readiness/lag and operator
state machine; `CLOSED` or `PAUSED` never automatically reopens after Pod
recovery. Critical inbox/progress/business outcomes and downstream Kafka ACK
after durable business commit stay correct across restart and replay; FIX
execution/delivery identities and effects must not be lost or duplicated.
Tests must distinguish **optional Market Data pressure** (real public FIX
business continuity with OPEN/eligible admission through baseline, pressure,
protection and recovery) from a **critical-Pod outage** (conservative admission
then replay/convergence and safe operator-mediated reopen).

Preserve Matching Lease fencing, dual SPSC Rings, deterministic replay,
atomic Kafka publication, fixed ownership, Kafka RF/minISR, critical CDC,
QuickFIX, Persistence, R18/R19 and existing CI. Market Data remains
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
Data with Query couples its lifecycle, read-model authority and R18 outage
tests. Redis cache/repair adds a removable optional dependency. The selected
single separate Unified service minimizes noncritical coordination at the
explicit cost of interrupted gRPC availability and no every-intermediate-
version delivery guarantee.

## Acceptance and activation

The successor specification, source-aligned tests and owning Issues establish
implementation and deployment acceptance. Use fresh, isolated, run-owned Local
generations and versioned Flyway; never automatically dual-publish, delete
critical slots/volumes, reset offsets or touch the canonical cluster/registry.
