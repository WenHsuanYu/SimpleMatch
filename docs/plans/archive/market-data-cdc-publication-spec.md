# Local Market Data CDC publication — implementation draft

Status: draft for issue-tracker publication and ticket-graph approval; not an executable GitHub issue.
Decision source: ADR-0013, accepted after the Q1–Q21 design discussion.

**Historical Local specification; superseded for future Local implementation
on 2026-11-29 by accepted
[ADR-0015](../../adr/0015-local-portfolio-runtime-and-unified-market-data.md)
and the [Unified Market Data specification](../local-unified-market-data-spec.md).**
The original CDC implementation/evidence and accepted closed tickets remain
historical; CDC publication completeness, WAL slot/recovery and second-topic
tests are not current **new Local** acceptance requirements. No historical
CDC-only unverified item is reclassified PASS. Critical Risk/Account CDC
and Kafka source correctness are not superseded. The later
[ADR-0018](../../adr/0018-single-five-owner-topology-and-unified-market-data.md)
also retires the legacy Market Data path from the accepted non-Local target.
Actual source retirement and deployment acceptance remain separate.

## Problem statement

Projection replicas currently run independent polling relays over the same outbox. A stale
batch can publish sequences 5, 6, 5, 6; timestamp and event-ID sorting can also reorder
same-instrument snapshots in a single relay. The streamer currently fans out complete snapshots
without a durable version floor. The project is in development with no legacy Market Data
outbox records to migrate. Preserve the existing Local WIP and non-critical projection boundary.

## Solution

Keep horizontally scalable projection consumers and atomic PostgreSQL projection/outbox writes.
Replace polling with one PostgreSQL Debezium source task in an independent two-worker Local
Kafka Connect cluster. Preserve every committed publication intent and allow at-least-once
delivery. The single streamer persists the latest accepted complete snapshot before public
fan-out or Kafka acknowledgment and rejects stale/duplicate visible updates. Bootstrap new
subscriptions from durable accepted snapshots without a gap or a regression.

## User stories

1. As a subscriber, I receive complete snapshots without older versions replacing newer ones.
2. As a reconnecting subscriber, I receive a current accepted snapshot before later updates.
3. As a subscriber, I do not need intermediate versions to interpret a complete snapshot.
4. As a subscriber, my slow connection does not block other subscribers.
5. As a projection owner, I commit state and its publication intent atomically before input ACK.
6. As a projection owner, I can run multiple replicas without overlapping polling publishers.
7. As a projection owner, I can rebuild the same history without replacing existing intent bytes.
8. As a projection owner, I detect inconsistent identities rather than silently overwriting history.
9. As an operator, I initialize a fresh Local environment without a legacy backfill or dual publisher.
10. As an operator, I can observe all committed intents reach Kafka, including after retries.
11. As an operator, I can recover a failed Connect worker using its existing durable checkpoint.
12. As an operator, I can recover from a temporary broker outage or leader change.
13. As an operator, I can distinguish a valid WAL resume from an initial snapshot.
14. As an operator, I can recover retained intents after a lost slot without destroying other slots.
15. As an operator, I can distinguish publication recovery from a projection rebuild.
16. As an operator, I can identify WAL growth and protect critical service resources.
17. As an operator, I retain outbox rows until a safe delivery watermark exists.
18. As a trading service owner, Market Data failure does not interrupt critical consumers or admission.
19. As a developer, I can verify these properties through existing public integration seams.
20. As a developer, I can complete isolated Local verification without changing canonical resources.

## Implementation decisions and constraints

- Use Kafka 4.4.0, the repository-pinned Java stack, Debezium 3.6.0.Final and PostgreSQL 18.4.
  Do not upgrade official librdkafka 2.14.2, introduce Kafka transactions or alter Matching.
- Retain the existing topic, instrument key and complete Protobuf snapshot contract unless a
  demonstrated history-identity requirement cannot be represented with existing fields.
  Do not introduce a new history-reset protocol in this slice; a genuine reset is limited to
  a fresh isolated Local environment.
- An Instrument Sequence is a business version within a projection history. Normal publication
  must preserve per-instrument order. Retries may duplicate or replay old snapshots; publication
  completeness and visible monotonicity are separate acceptance properties. Generation time is
  observation metadata, not an ordering key.
- Outbox intents are append-only and immutable. Preserve the original stored bytes during a
  same-history rebuild even if the observation clock changes. Verify the identity, source
  evidence and business contents before treating a replayed intent as equivalent. Do not
  suppress conflicts with an unconditional insert-ignore. Keep projection/inbox/progress and
  intent persistence atomic; do not delete retained intents during rebuild.
- Establish a valid CDC capture boundary before any new projection intents are created.
  An empty-table initial snapshot followed by a verified streaming boundary is a candidate
  mechanism, not a substitute for proving startup safety. The exact configuration must be
  verified against the pinned connector. Only CDC publishes in the completed design.
- Use one independent Local distributed Connect group with two workers and unique internal
  config, offset and status topics, a dedicated slot and publication, and one source task.
  Reuse existing deployment/test conventions. Do not edit the Risk/Account connector semantics.
- Resume an intact slot from its durable checkpoint. A lost slot/WAL requires controlled
  recovery from retained immutable intents; it is not normal restart. Prove coverage of the
  retained set and a gap-free handoff to streaming before declaring recovery. Recovery may
  replay earlier events; downstream monotonicity must hold. No automatic slot deletion or
  arbitrary connector offset resets. Exact lost-slot operator steps remain to be verified.
- Monitor slot lag, retained WAL, disk and publication lag. Establish a measured Local budget
  and demonstrate the protection response; merely stopping Market Data writes does not bound
  WAL retained from other writers. Do not alter global WAL limits or critical slots. If the
  required protection cannot be established with a scoped mechanism, surface a blocker rather
  than weakening isolation. Disable automatic outbox cleanup; retention watermark design is
  a follow-up after reliable delivery evidence exists.
- Keep streamer-owned latest accepted state in PostgreSQL, independent of projection progress.
  Persist first; then fan out and acknowledge Kafka. A retry following a crash after persistence
  must not regress the accepted state. Redis is disposable. Use Flyway for schema evolution.
- Within the same history, lower sequence is stale; equivalent equal sequence is duplicate;
  higher complete snapshot can be accepted without waiting for intermediate versions. An
  inconsistent equal identity/version must not overwrite accepted state. Define explicit
  validation/error behavior and verify it rather than silently conflating conflict and duplicate.
- Retain one streamer replica and Recreate strategy. Subscription bootstrap and live handoff
  must be coordinated so an accepted update cannot disappear between loading initial state and
  registering for live updates. Preserve bounded slow-subscriber isolation; do not assume the
  initial snapshot set fits the existing live queue. Network delivery is not exactly once.
- Respect AGENTS.md, existing Java/Flyway conventions, scope and WIP. Local only; no additional
  branches/worktrees, push, unapproved commits, canonical cluster/registry changes, secret-file
  access, CI changes, or bypass of the clean-source guard.

## Testing decisions

User-approved public seams: Projection Application Service; PostgreSQL-to-Debezium-to-Kafka;
Streamer Kafka Consumer; gRPC Subscription; isolated Local Kubernetes public interfaces.
Extend the existing projection application-service, runtime publication, Flyway, CDC connector
contract/integration, streamer consumer/broadcaster/gRPC and Kubernetes verification owners.
Test observable behavior, not internal SQL implementation or synthetic publisher substitutes.

Required checks:

- RED for rebuild deleting a pending intent, then GREEN preserving original bytes across
  replay under a changed clock, with exact sequence/identity and rollback on conflicting replay.
- Normal multiple-replica projection of the same instrument's source history, including
  same-millisecond events, independent instruments and input recovery; verify atomic state/intent
  and contiguous progress through independent Kafka replay and database receipts.
- Fresh capture boundary, no active polling relay, exact key/payload and all committed intent
  identities present in Kafka. Normal per-instrument order is checked independently of counts.
- Connect worker failure, broker leader change, outage after completed initial capture, actual
  streaming WAL checkpoint continuation with new process, and lost-slot recovery. Preserve
  durable progress evidence and independently audit missing/duplicate/conflicting events.
- Stale, duplicate, higher version and identity conflict at the consumer seam; persistence failure
  cannot cause ACK or visibility. Recreate after persistence-before-fan-out and reconnect through
  gRPC; bootstrap/live race cannot lose the latest accepted version or regress it. Preserve
  bounded slow subscriber behavior.
- Measured Local WAL pressure and critical-service isolation; no claim that a separate Connect
  group alone isolates shared PostgreSQL or Kafka. No automatic outbox cleanup.
- Run relevant service suites, Flyway checks, static analysis, CDC and isolated Kubernetes tests.
  Separate focused PASS from full Local certification. verifyAll requires clean committed
  source and remains blocked while the existing WIP is uncommitted; never bypass the guard.

## Proposed ticket graph (not yet published or approved)

| ID | Vertical slice | Blocked by | Independent acceptance |
| --- | --- | --- | --- |
| MD1 | Preserve immutable publication intents through projection rebuild | None | Public projection/rebuild seam preserves original intent bytes, versions and conflict evidence; existing runtime behavior remains usable. |
| MD2 | Publish new Local projection intents through CDC alone | MD1 | Fresh isolated PostgreSQL and Kafka capture yields all exact snapshots in normal per-instrument order, with no polling publisher; own connector topics, slot and workers. |
| MD3 | Persist monotonic streamer acceptance | None | Real PostgreSQL state, consumer and ACK seam reject stale/duplicate/conflicting updates, recover after restart and persist before ACK/fan-out. |
| MD4 | Bootstrap reconnecting public subscriptions | MD3 | Public gRPC subscriber receives durable current snapshot plus gap-free monotonic live handoff; slow subscriber remains isolated. |
| MD5 | Recover CDC and protect shared resources | MD2 | Task takeover, broker leader change, real streaming resume, lost-slot procedure, measured WAL budget and critical connector isolation. |
| MD6 | Certify complete Local publication and visibility | MD2, MD4, MD5 | Existing Local verification owner demonstrates the combined flow and isolation, with independent Standards and Spec review, retro and exact cleanup. |

The graph is proposed, not a replacement for GitHub issue state. Execute serially in the existing
master worktree under the user's Git constraints; independent read-only reviewers can still be
parallel. Do not create an integration branch or separate implementer worktrees. Each approved
ticket needs its own RED/GREEN, relevant tests, independent review and retro. Do not mark tickets
resolved on the strength of a draft or a focused fixture alone.

## Out of scope

Legacy outbox data migration, dual-publisher cutover, staging/production, new broker transactions,
librdkafka fork, changes to Matching authority, Redis as a durability authority, streamer scale-out,
automatic outbox deletion, non-isolated destructive history reset, and unapproved Git or deployment
mutations.
