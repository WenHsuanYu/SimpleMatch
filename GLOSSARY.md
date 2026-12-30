# SimpleMatch Matching and Event Delivery

This vocabulary distinguishes partition authority, publication consistency, and downstream consumption. A guaranteed property must not be confused with a candidate protocol or an unverified implementation.

## Authority and publication

**Matching Owner Authority (Strict P0)**:
The stronger future cross-owner target that, after a partition's authority passes to a successor, a superseded Matching owner cannot produce newly visible authoritative results, regress authoritative input progress, or reverse-fence the successor. It is not a current Local acceptance gate or a certified guarantee. Normal lifecycle handling permits availability-only reverse fencing, never data loss, duplicate authoritative effects, or regressed progress.
_Avoid_: Process exclusivity alone, consumer group membership alone

**Matching Process Incarnation**:
A single lifetime of a Matching process from creation until termination, including any pauses. Restarting creates a new incarnation even within the same Pod. Incarnation identifies process-local observations and diagnostics; a healthy change alone does not revoke Gateway OPEN.
_Avoid_: Pod UID, Kafka producer epoch, trading session identity

**Reverse Fencing**:
A superseded process's delayed or repeated producer initialization invalidates its successor's producer authority. Distinct from a loss of committed data or regression of source progress; it may cause temporary unavailability.
_Avoid_: Duplicate business effect, ordinary producer fencing of a predecessor

**Matching Terminal Stop**:
The irreversible end of processing in the current incarnation on shutdown, producer fencing, unknown commit outcome or fatal failure. Intake stops and readiness is withdrawn; the next process recovers from Kafka. Shutdown does not require all pending commands to commit, and no terminal process may reinitialize its producer to resume processing.
_Avoid_: Trading Session Close, temporary backpressure, Broker fencing proof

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

**Possible Submission**:
An intent for which a downstream submission may already have occurred.
Its outcome requires authoritative reconciliation rather than a local
assumption that it was rejected, withdrawn or never submitted.
_Avoid_: Unsent intent, terminal rejection, transport failure outcome

## Account authority

**Daily Trading Limit**:
The approved per-account maximum buy notional for one trading day. Buy fills
consume it; sell fills do not replenish it. Unfilled buy orders reserve part of
the limit. Each new trading day starts with the approved limit fully available;
ordinary recovery preserves the current day's usage.
_Avoid_: Cash balance, sell proceeds

**Reservation**:
The trading authority held for one order: buy notional or sellable quantity.
Fills consume the corresponding authority and cancellation or expiry releases
only the unfilled remainder.
_Avoid_: A second daily limit, a second deduction at session close

**Trading Session Close**:
The operator-requested end of trading, with admission stopped and outstanding
accepted commands and required terminal business effects completed before the
next trading day starts.
_Avoid_: Admission closure alone, ordinary service restart

## Matching command processing

**Matching Command Admission**:
Acceptance of an assigned journal record for local Matching execution or recognition as a duplicate, subject to session, identity, ordering, capacity, verified recovery and nonterminal runtime state.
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
The stable, explicitly present committed-next offset C for the assigned partition in the shared Matching consumer group. C is the exclusive end of deterministic replay [0,C) with publication suppressed and the first offset eligible for live processing after verified recovery. Explicit C=0 is valid for a fresh initialized session; missing progress never means zero.
_Avoid_: Local checkpoint, log end offset, pending commit candidate

**Verified Recovery Completion**:
Completion of the fixed committed prefix with the expected Open Barrier when C>0, pinned source and trading identity, valid end-of-input processing and contiguous completed watermark restored locally before seek to C. C=0 has an empty prefix and does not itself establish business readiness before Open Barrier. A per-command writer step cannot certify full recovery.
_Avoid_: Callback success, process readiness alone, new broker commit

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

**Market Data Source Consumption Completeness**:
Every committed-visible Matching event record in the complete retained source prefix, including one without a visible Snapshot change, is durably and atomically accounted for with inbox identity, book transition, latest complete view, internal projection generation, and exact per-partition progress before source acknowledgment. Missing initial-book boundary, missing visible history, and identity conflicts fail closed for Market Data alone. The contract does not require every intermediate version to reach a subscriber.
_Avoid_: Ignoring intermediate Matching records, every-version client receipt

**Latest Committed Market Data Snapshot**:
The complete, latest per-instrument public view durably persisted with source progress; a new subscription bootstraps this state and joins newer live updates. Neither a Matching authority claim nor proof of a prior client receipt.
_Avoid_: Raw Matching book, last attempted network write

**Market Data Update Attempt**:
An immediate full five-level Snapshot notification attempt per newly accepted visible source change during healthy operation. Bounded queues, stale/duplicate filtering, and subscriber isolation mean this is not guaranteed receipt of every intermediate version.
_Avoid_: Timed coalescing, delta, network exactly-once

**Monotonic Market Data Visibility**:
Within one internal projection history and one active subscription, a newly delivered complete **Market Data Snapshot** cannot regress the accepted **Instrument Sequence** for that instrument; duplicate/stale versions do not become new visible updates. Reconnect bootstraps the latest committed version and starts a new subscription watermark. Cross-subscription numerical sequence comparison is not guaranteed across changed projection histories, including a fresh isolated generation.
_Avoid_: Strictly increasing physical log, cross-subscription generation comparison, exactly-once delivery

**Market Data Projection Generation / Subscription Boundary**:
An internal durable generation identity distinguishes independent projection histories. Ordinary restart preserves that identity; a fresh isolated generation is distinct from ordinary recovery. Each new subscription resets its per-instrument version watermark; trading session identity is not generation identity.
_Avoid_: Trading session identity, globally comparable Instrument Sequence

## Local verification

**Backend Acceptance**:
The complete deployed Local business scenario that establishes the required
cross-service correctness, security, recovery, and diagnostic-isolation
contracts for a Spec. It is not a product release or a substitute for the
Spec's independent required verification.
_Avoid_: Resting Buy scenario, global test aggregation
