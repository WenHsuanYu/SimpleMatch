# Local Market Data — source-backed complete snapshots and best-effort gRPC

Status: Accepted Local architecture and verification contract.
Scope: Local five fixed Matching owners with Artifact-derived Book counts.
[ADR-0022](../adr/0022-environment-topology-and-derived-capacity.md)
owns shared application topology; [ADR-0015](../adr/0015-local-portfolio-runtime-and-market-data-service.md)
and [GLOSSARY](../../GLOSSARY.md) define the retained Local contracts.
Authoritative Matching and critical consumer/admission contracts remain unchanged.

## 1. Ownership and flow

```text
matching.events (5 source partitions; authoritative and retained)
  └─ Market Data Service (one Local Recreate Pod, independent from Trading Query)
      ├─ Kafka Source Reader: complete committed visible history, identity validation
      ├─ PostgreSQL transaction: source inbox + Book + last trade/top five
      │  + full-depth totals + latest complete Snapshot + internal generation + exact progress
      └─ gRPC Broadcaster: bounded per-subscriber full-snapshot attempts
           └─ bootstrap latest committed Snapshot on every new subscription
```

Trading Query, Risk, Account and Trade Ledger each run one Local `Recreate`
application Pod; there are no Local application PDBs for those services or
the retired Projection. Gateway is separately single and keeps its existing
operator state machine. Critical Risk/Account Kafka Connect keeps two workers
and its existing worker group/connector configuration and durability.

No Local Market Data Connect group, CDC slot/publication/internal topics,
Market Data publication Outbox, second `marketdata.events` topic, separate
Projection/Streamer Deployments, Local Redis Service/Deployment, Kafka
transaction or Market Data admission dependency is allowed in the final
target. A live legacy generation is **not** silently migrated or co-run with
the successor; use a fresh isolated generation and audit retained history.

## 2. Acceptance criteria and independent oracles

**MDS-01 — source completeness and initial boundary.**
Independently prove both Kafka topic identities, all five retained Open
Barriers on `matching.commands`, complete initial session/artifact/routing
identity and the empty initial event boundary for fresh pinning. For an
existing generation, reconcile complete retained `matching.events` history
with PostgreSQL durable checkpoints using `read_committed`. Process every
visible record in order, including no-visible-change records. Control
markers and aborted records are not business gaps; an arbitrary missing
visible record, truncated retention or conflicting key/identity/bytes fails
closed. Persist exact expected-next offset, source identity and provenance;
never adopt an arbitrary first offset. Independently inspect source and PG
inbox/progress.

**MDS-02 — PostgreSQL atomicity and ACK ordering.**
One transaction commits inbox identity, per-record order-book transition,
last trade/top five and full-depth totals, latest complete snapshot, internal
projection generation
and exact per-partition progress. A Kafka Source ACK is allowed **only after
that PG commit**. Test pre-commit failure, PG commit→Kafka ACK crash,
duplicate replay, invalid identity and lost PG transaction. No durable
progress without the corresponding book and latest view; no twice-applied
business transition on replay. The public gRPC sink cannot hold the source
ACK hostage.

**MDS-03 — complete public depth update attempts.**
Every newly accepted **visible** Snapshot update triggers an immediate
attempt to send an entire per-instrument protobuf Snapshot to eligible gRPC
subscriptions, rather than periodic batching, only-last-event sampling,
Delta or a separate Kafka publication. Snapshot sequence is ordered by
Instrument Sequence within one internal history, never timestamps.
The best five levels per side expose exact remaining shares and resident order
counts; full-depth shares and counts include undisplayed levels. Any resting
Book mutation changes public totals or last trade and advances sequence, even
outside the displayed five. Duplicate and unbooked IOC/FOK terminal events do not.
Attempt does not guarantee client receipt or exactly-once network delivery.

**MDS-04 — race-safe subscription bootstrap and live handoff.**
Every new subscription bootstraps the latest PG-committed complete Snapshot.
Registration, initial read and live fan-out must be version-fenced or
rechecked so a commit concurrent with subscribing does not silently lose
the latest value. Each new stream resets its per-instrument watermark;
stale/duplicate versions and callbacks from older subscriptions are rejected.
Retain bounded queues and terminate/refresh known failing/slow subscribers.

**MDS-05 — failure isolation and non-atomic publish.**
Inject PG commit→gRPC fan-out failure and service crash; clients may miss
intermediate versions, but the latest PG state must survive and be present
after reconnect. Fan-out failure never rewinds committed PG state, causes
double replay effects or becomes a synchronous trading/admission dependency.
No unbounded retry/queue; a known failed stream is not left silently stale.

**MDS-06 — ordinary restart, retained-source proof and generation continuity.**
Retain committed Book/latest/inbox/progress/generation. Ordinary restart
verifies the complete retained source, reconciles the durable prefix and
processes the uncommitted-to-PG backlog in order; every visible business
record commits atomically before Kafka ACK. Require fresh complete all-five
assignment proof and matching configured generation/image before PostgreSQL
seek or authenticated live exposure. Preserve restricted pooled identity,
transaction row serialization and checkpoint/sequence checks. Under the
approved #351/#404 Local singleton model, use one authorized instance and fixed
consumer group with healthy `Recreate` or bounded graceful stop/delete before
replacement. No physical PostgreSQL lifetime lock, idle liveness connection,
or replacement ownership mechanism is required. Reconnect/bootstrap the latest
committed Snapshot. Same-history replay reproduces deterministic business state
and monotone Instrument Sequence. Incomplete retention, identity conflict or an
irrecoverable projection fails closed for Market Data alone. Do not
fabricate a baseline, reset critical offsets or automatically repair by
destructive same-session offline rebuild. A fresh isolated generation
requires separate authorization. Public Proto remains unchanged;
`trading_session_id` is not a generation marker.

Use a bounded nontrivial five-partition retained-history workload including
committed prefix, backlog and visible/nonvisible positions. Preserve
restricted-principal, source identity, gap, transaction and slow-client
negative cases. Same-session offline rebuild and deployed stop/rebuild/start
acceptance cases are **RETIRED**.
Actual PG/source operation failure stops unsafe updates and terminates affected
live streams. Latest committed state is not proof of current market state.
Independent groups/processes, force-delete and node partitions are outside the
approved failure model. Preserve ordinary reader/stream termination before
replacement and reconnect boundaries. A production-sized 30-day
replay or maintenance SLA is not an additional Local gate.

**MDS-07 — Local topology and retirement.**
Render exactly one Market Data `Recreate` Deployment plus one each
Trading Query, Risk, Account and Trade Ledger `Recreate` app Pod. Render no Local
app PDB, Redis Deployment/Service, second Market Data Kafka publication
topic, Market Data Connect/CDC/Outbox or orphan jobs/services/config/
NetworkPolicy/connector callers. Preserve
five fixed owner and partition identities under ADR-0023, approved market
reference routing, Kafka three brokers RF3/minISR2, the critical two-worker
Connect group, existing critical source tasks and PG state authority.
Use forward-only versioned Flyway migrations and no dual publisher.

**MDS-08 — distinct critical failure envelopes.**
(A) **Optional Market Data pressure:** in the *same run* verify baseline,
pressure, protection and recovery; in each phase critical admission is
eligible/**OPEN**; require actual public FIX IOC submission/receipt during impairment and after recovery, with compatible baseline evidence and independently audited Risk/Account terminal facts, Matching event,
Trade Ledger effects, FIX Inbox/SENT, correct keys/IDs/progress and no
forbidden quarantine. Market Data never becomes admission dependency.
(B) **Sole critical application Pod fault:** Risk/Account/Trade Ledger
failure may trigger Gateway fail-closed; verify restart/replay/convergence,
no duplicated effects and **only operator-controlled** safe reopen.
Envelope (B) is not evidence that (A) passed. Preserve Trading Query-zero-Pod R18
and retained R19 security/replacement tests.

**MDS-09 — real workload completion.**
Complete the approved five-owner representative workload and applicable
functional/recovery tests under the [Matching Local specification](matching-local-safety-and-verification.md).
Preserve source, image/profile, business fault/recovery and cleanup evidence.
Requests/Limits remain deployment configuration; mandatory memory estimates,
cgroup/RSS/OOM history and JVM measurements are not acceptance prerequisites.

**MDS-10 — independent verification.**
Use current-source tests at the existing Kafka/PG/gRPC/application,
Kubernetes and public FIX seams. Preserve native task selection, safety,
critical CDC/Flyway, R18/R19, source identity and owned cleanup.
Apply [L0–L3 acceptance](../verification/local-production-like-certification.md#spec-level-acceptance-policy)
and independent Standards/Spec review; no mandatory global aggregate.

### Proportional deployed acceptance

- Use the approved bounded five-owner FIX workload and real journal/health
  checks; do not substitute a synthetic probe. Maintain RF3/minISR2,
  two critical Connect workers and all five fixed owner/partition mappings.
- Preserve the baseline, MDS impairment, protection and ordinary
  restart/recovery/reconnect timeline. Require genuine OPEN/eligible
  admission evidence throughout; actual FIX IOC/trade during impairment
  and after recovery must reach authoritative Matching, durable Risk/Account/
  Trade Ledger and QuickFIX delivery without quarantine. Baseline may reuse
  compatible real transaction evidence; protection need not duplicate the
  entire trade/DB query matrix.
- Exercise a representative critical sole-Pod fault separately: fail closed,
  restart/replay/converge, explicitly operator-reopen. Retain other critical
  owner tests at their existing seams. Trading Query R18/R19 retain their own criteria.
- Risk append-only authorization uses real restricted Runtime INSERT and
  pre-observation UPDATE/DELETE/TRUNCATE denial. Reuse compatible #277/#276
  transaction/CDC/replay evidence for #271; no duplicate implementation or
  full deployment for an independent authorization verdict.
- Use the applicable L0–L3 evidence and actual independent reviews for
  owning Issue acceptance. Do not narrow existing task/CI scope or claim
  unexecuted aggregate/Hosted acceptance.

## 3. Workflow and dependencies

Implement and verify source/PG transaction, source identity, gRPC bootstrap/
handoff, Local manifests and owner schema at their respective seams. Retain
forward-only Flyway and complete source proof. Incomplete source fails closed.
Follow the current Local acceptance policy, preserve genuine prerequisites,
and never dual-publish, bypass Flyway, delete shared critical slots/volumes,
reset critical offsets, operate canonical resources or auto-open trading.

## 4. Scope and status

Remaining Local acceptance and project-wide source retirement are tracked in their
owning Issues. Staging/Production deployment is outside the Local-only scope.
