# SimpleMatch Matching and Event Delivery

This vocabulary distinguishes partition authority, publication consistency, and downstream consumption. A guaranteed property must not be confused with a candidate protocol or an unverified implementation.

## Authority and publication

**Matching Owner Authority (Strict P0)**:
The stronger cross-owner safety target that, after a partition's authority passes to a successor, a superseded Matching owner cannot produce newly visible authoritative results, regress authoritative input progress, or reverse-fence the successor. It is **not an extra current Local verification gate** or a certified guarantee; the Local requirements, acceptance checks and current evidence are defined only in [Matching Local safety and verification](docs/plans/matching-local-safety-and-verification.md).
_Avoid_: Lease ownership alone, Kafka group membership alone

**Matching Process Incarnation**:
A single lifetime of a Matching process from creation until termination, including any pauses, distinct from both its hosting Pod identity and any generation of partition ownership it may acquire. Restarting the process creates a new incarnation even if it runs in the same Pod.
_Avoid_: Pod UID, Partition Ownership Generation

**Matching Lease Acquisition Eligibility**:
The permission for a contender to attempt conditional acquisition of a Matching partition's Lease; eligibility does not itself authorize processing.
_Avoid_: Confirmed ownership, successful acquisition

**Local Partition Ownership Permission**:
The infrastructure-derived authority for a Matching runtime to admit local partition processing and external effects, distinct from **Matching Owner Authority** across old and new process incarnations.
_Avoid_: Broker fencing, readiness

**Lease Readiness Confirmation**:
The confirmed Lease state required by Matching readiness, distinct from **Local Partition Ownership Permission** that may remain valid during bounded renewal uncertainty.
_Avoid_: Overall runtime readiness, processing permission

**Atomic Matching Publication**:
The requirement that all Kafka output events for one accepted Matching command and advancement of its source input progress become committed together, or neither becomes committed.
_Avoid_: Atomic downstream delivery, globally atomic business execution

**Downstream Convergence**:
The guarantee sought for independently consuming projections and gateways: they may temporarily disagree, but must eventually reach the deterministic authoritative result through durable retries, idempotency, and recovery.
_Avoid_: Cross-service atomic visibility, immediate consistency

## Gateway ingress

**Authoritative Observation**:
Source-owned trading and recovery facts whose validity and freshness are
required for Gateway operational admission decisions.
_Avoid_: Monitoring sample, dashboard status

**Diagnostic Telemetry**:
Measurements and traces used to explain system behavior without granting
trading, recovery or data-integrity authority.
_Avoid_: Authoritative Observation, business acceptance verdict

**Durable Receipt**:
The Gateway's durable preservation of a validated, authenticated command
intent bound to its original trading session and business identity, before
any downstream submission. It does not establish Risk acceptance, an
Account reservation or Matching execution.
_Avoid_: Risk admission, FIX execution acceptance

**Receipt-only Permission**:
Bounded permission from the existing Gateway operational authority to
receive durable intent during a specifically authorized temporary database
interruption, without granting trading submission permission.
_Avoid_: OPEN, automatic recovery, second admission authority

**Possible Submission**:
An intent for which a downstream submission may already have occurred.
Its outcome requires authoritative reconciliation rather than a local
assumption that it was rejected, withdrawn or never submitted.
_Avoid_: Unsent intent, terminal rejection, transport failure outcome

## Matching command processing

**Matching Command Admission**:
Acceptance of an assigned journal record for local Matching execution or recognition as a duplicate, subject to session, identity, ordering, capacity, and ownership requirements.
_Avoid_: Gateway operational admission, execution completion, Kafka offset commit

**Duplicate Matching Command**:
A command with a previously accepted command identity and matching payload fingerprint within the same pinned session. Its journal position still requires completion tracking, but its business effects are not executed again.
_Avoid_: Duplicate Kafka offset, conflicting command identity, ignored journal record

**Matching Execution Completion**:
Verified completion of a distinct Matching command's execution and its complete ordered output frame sequence, including the end-of-input marker. For an Open or Close Barrier, this is the normal session transition point.
_Avoid_: Input acceptance, publication acknowledgment, offset commit

**Matching Publication Completion**:
Completion of a live Matching command requires confirmed atomic commitment of its complete output set (including zero outputs) and source progress.
_Avoid_: Execution completion alone, Produce ACK alone under atomic publication, downstream convergence, standalone offset commit

## Matching recovery

**Committed Recovery Boundary**:
Kafka's committed next input offset for the assigned partition, which is the exclusive end of suppressed recovery replay and the first offset eligible for normal live processing after verified recovery.
_Avoid_: PVC watermark, Kafka log end offset, ownership permission

**PVC Recovery Locator**:
Persisted pinned session metadata and an Open Barrier coordinate with an inclusive last-known committed offset. The coordinate accelerates recovery; the persisted watermark is not the authoritative committed recovery boundary.
_Avoid_: Order-book snapshot, authoritative input journal

**Verified Recovery Completion**:
Completion of the fixed recovery range with its expected Open Barrier, valid end-of-input processing and contiguous completed watermark restored locally before seek. A per-command writer step cannot certify full recovery.
_Avoid_: Callback success, ownership permission, new broker commit

## Consumer contracts

**P4 Consumer Compatibility**:
The requirement that Matching-event consumers handle the authoritative Kafka publication and consumption semantics without losing, misordering, or duplicating business effects across crashes and retries.
_Avoid_: Command Completion Protocol

**Verified Matching Read Authority**:
Evidence that a Matching event belongs to the retained source instance and is delivered in committed source order from an independently established durable next offset. It permits physical offset gaps without treating an arbitrary higher offset as proof of complete source consumption.
_Avoid_: Physical offset adjacency, Kafka group offset alone, caller-asserted offset

**Command Completion Protocol**:
A separate, currently unactivated candidate protocol that certifies the complete ordered output set of one Matching command, including commands with no business events.
_Avoid_: P4 Consumer Compatibility, Kafka transaction itself

## Market data

**Market Data Snapshot**:
A complete, independently usable public market-data view of one instrument, derived from a Matching event rather than an incremental change to an earlier view.
_Avoid_: Market data delta, authoritative order book

**Instrument Sequence**:
The ordered version number of a **Market Data Snapshot** for an instrument within its projection history, rather than its publication time or event identity.
_Avoid_: Kafka offset, timestamp, event ID

**Market Data Source Consumption Completeness (Local Unified)**:
Every committed-visible `matching.events` source record in the complete retained source prefix, including one without a visible Snapshot change, is durably and atomically accounted for in PostgreSQL with inbox identity, Book transition, latest complete view, internal projection generation and exact per-partition progress before Kafka source ACK. Missing initial-book boundary, missing visible history and identity conflicts fail closed for Market Data alone. The contract does not require every intermediate version to reach a gRPC client.
_Avoid_: Ignoring intermediate Matching records, gRPC every-version receipt

**Latest Committed Market Data Snapshot (Local Unified)**:
The complete, latest per-instrument public view durably persisted in PostgreSQL with source progress; a new gRPC subscription bootstraps this state and joins newer live updates. Neither a Matching authority claim nor proof of a prior client receipt.
_Avoid_: Raw Matching Book, last attempted network write

**Market Data Update Attempt (Local Unified)**:
An immediate full five-level protobuf Snapshot notification attempt per newly accepted visible source change during healthy operation. Bounded queues, stale/duplicate filtering and subscriber isolation mean this is **not** guaranteed receipt of every intermediate version.
_Avoid_: Timed coalescing, Delta, network exactly-once

**Monotonic Market Data Visibility**:
Within one internal projection history and one active gRPC subscription, a newly delivered complete **Market Data Snapshot** cannot regress the accepted **Instrument Sequence** for that instrument; duplicate/stale versions do not become new visible updates. Reconnect bootstraps the latest PostgreSQL-committed version and starts a new subscription watermark. Cross-subscription numerical sequence comparison is **not guaranteed** across changed projection histories, including a fresh isolated generation.
_Avoid_: Strictly increasing physical Kafka log, cross-subscription generation comparison, exactly-once delivery

**Market Data Projection Generation / Subscription Boundary (Local Unified)**:
An internal durable generation identity distinguishes independent projection histories. Ordinary restart preserves that identity; a fresh isolated generation is distinct from ordinary recovery. Each new gRPC subscription resets its per-instrument version watermark; `trading_session_id` is not generation identity, and the existing public protobuf has no required generation field.
_Avoid_: Trading Session identity, globally comparable Instrument Sequence

## Local verification

**Backend Acceptance**:
The complete deployed Local business scenario that establishes the required
cross-service correctness, security, recovery and diagnostic-isolation
contracts for a Spec. It is not a product release or a substitute for the
Spec's independent required verification.
_Avoid_: Resting Buy scenario, global test aggregation

**Focused Risk Command Verification**:
The independent direct Risk Admission gRPC-to-durable-Outbox/Kafka witness
with its authorization contract, rather than **Backend Acceptance**.
_Avoid_: Complete backend verification
