# Simplify the Local portfolio runtime and unify Market Data

Status: **accepted** (owner approval: 2026-11-29, Asia/Taipei).
Scope: **Local 5 Matching owners / 400 books per owner only**.
Supersession: [ADR-0018](0018-single-five-owner-topology-and-unified-market-data.md)
replaces this decision's Local-only topology boundary and Standard/legacy retention rules.
Other correctness rules remain applicable. The 2026-12-09 owner amendment
below supersedes mandatory memory measurements and generic infrastructure
identity attestations, not the actual workload or recovery requirements.
The original scope below records the decision made on 2026-11-29.
Implementation and deployment: **not authorized by this ADR**.
Successor specification: [Local Unified Market Data](../plans/local-unified-market-data-spec.md).
Design and reasoning record: the non-normative Local portfolio simplification
review, Sections 8–13 (retained separately in the working repository).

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
  Local remains five partitions, up to 400 Order Books per owner, with its
  approved day-specific routing artifact. Standard remains 15 partitions /
  150 books and is not modified.
- Keep the **critical Risk/Account Kafka Connect cluster at two workers** and
  its independent group/connector tasks, offsets, publications, slots and internal
  topics. Keep the three Kafka brokers and RF3/minISR2 guarantees.
- Retire the **Local-only** Market Data Projection (two Pods), Market Data
  Streamer (one Pod), its dedicated two-worker Kafka Connect group and
  publication/slot/internal topics, the second `marketdata.events` stream and
  publication Outbox/relay path. Retire the Local Redis Deployment/Service.
  Query uses PostgreSQL directly. The 2026-12-10 owner decision (#326)
  supersedes the earlier optional Redis adapter and retires it in all profiles.

## Unified Market Data: durable source, best-effort public delivery

`matching.events` remains the authoritative ordered input journal. The separate
Unified service contains logically distinct Kafka Source Reader, Projection,
PostgreSQL Store and bounded gRPC Broadcaster modules. For **every contiguous
assigned source record**, one PostgreSQL transaction atomically commits its
inbox identity, order-book mutation (if any), latest complete five-level Snapshot,
internal projection generation and exact per-partition source progress.
Even a source record with no visible Snapshot change must be accounted for.
Only **after PostgreSQL commit** may the Kafka source record be ACKed.
Commit-before-ACK crashes replay idempotently. Missing initial checkpoint does
not authorize assuming an arbitrary first offset: establish the retained complete
initial-book/session boundary and expected next offset. Conflicting source
identity, unfillable gaps or insufficient retained history fail closed **for
Market Data only**.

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
An ordinary Pod restart retains Book/latest/progress/generation. A full
operator-controlled rebuild first proves that `matching.events` retention
reconstructs the initial state, fences the old writer, closes all old streams
and durably establishes a new **internal projection generation** before exposing
new data. The public `proto/marketdata_runtime_v1.proto` is unchanged:
**each new subscription is a version-watermark boundary**; clients must not
compare numeric Instrument Sequence across independent subscriptions when a
history reset may have occurred. `trading_session_id` is not generation ID.

This deliberately replaces the Local **Market Data Publication Completeness**
requirement to deliver every committed Outbox intent into `marketdata.events`
with **complete, source-backed PostgreSQL projection** plus **best-effort gRPC
visibility**. It does **not** authorize skipping source Matching records.
The predecessor [ADR-0013](archive/0013-market-data-cdc-publication.md) and its
[CDC spec](../plans/archive/market-data-cdc-publication-spec.md) remain discoverable
as historical records; their Local CDC/outbox publication mechanics are
superseded **prospectively**, not retroactively certified PASS.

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

Matching Lease fencing, dual SPSC Rings, deterministic replay, Kafka
ACK-before-commit journal protocol, fixed ownership, Kafka RF/minISR, Risk
and Account critical CDC, QuickFIX, Persistence, R18/R19, existing CI and the
unfiltered final `verifyAll` guard are unchanged. Market Data remains
noncritical to trading admission. No Staging/Production or Standard change
is authorized.

## Local resource acceptance — amendment of 2026-11-29

The owner **withdraws the former 30,000,000,000-byte aggregate declared
Memory Limits cap**. Do not fail or pass a test solely by comparing steady,
planned, live, rollout or helper-limit totals against a fixed overall byte
threshold. Historic 29,964,107,776 B steady / 35,869,687,808 B planned
figures are an uncalibrated diagnostic what-if, not compliance evidence.

Keep meaningful individual container Requests/Limits, node schedulability
and loaded phase/UID/container measurements (RSS, cgroup current/peak/OOM
events, node MemoryPressure, Jobs, helpers, sidecars, rollout overlap).
**Gate 4 must genuinely complete** the selected five-owner/400-book stress
and applicable safety/functional/recovery tests with no unexpected
OOMKilled, cgroup OOM, node MemoryPressure, persistent unschedulability or
resource-induced instability. Missing decisive observations are UNVERIFIED;
real failures remain NO-GO. Gate 5 is **blocked until Gate 4 actually PASSes**,
and Gate 6 still requires full current-source certification. No retrospective
PASS follows from lifting the numeric cap. The old #255/#259 policy is
preserved as historical accepted design and explicitly superseded here.

### Owner amendment — 2026-12-09

The original resource-acceptance requirements above are historical where
superseded. [#310](https://github.com/WenHsuanYu/SimpleMatch/issues/310)
retires mandatory static memory estimates, RSS/cgroup/OOM history and JVM
measurements; Kubernetes Requests/Limits remain deployment configuration.
Real five-owner stress, readiness, correctness and recovery must still
complete. [#329](https://github.com/WenHsuanYu/SimpleMatch/issues/329)
delegates disposable cleanup to native Kind with an explicit Docker context,
unique run name and private kubeconfig, preserving business-specific fault
identities. No historical result is reclassified as PASS. Existing CI and
mandatory Gate entry points remain unchanged.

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

This accepted decision governs the Local design. It is **not by itself** evidence
of implementation or complete Local certification: the current repository
contains a Unified Market Data source implementation and a selected Local
deployment path, but the successor specification, current source-aligned
tests and owning GitHub acceptance criteria must establish each implementation
and deployment claim separately. Preserve historical
CLOSED CDC issues/evidence and explicitly classify obsolete Local CDC tests
as **RETIRED**, never PASS. Use forward-only Flyway and fresh, isolated,
run-owned Local generations; do not automatically dual-publish, delete
critical slots/volumes, reset offsets or touch the canonical cluster/registry.
Implementation, environment actions and final certification each require
their own subsequent authorization and current-source evidence.
