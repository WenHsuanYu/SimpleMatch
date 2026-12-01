# Isolate market-data CDC publication

Current status: **SUPERSEDED / HISTORICAL for Local** by ADR-0015 and ADR-0018;
the former Market Data CDC #245/#252–#254 acceptance is no longer an active Local
gate. Original status: accepted design, with its own historical verification incomplete.

Historical-status clarification: this first-line status records the original
ADR proposal and is not a current inventory of the retained legacy source.
The legacy Projection/Connect implementation later gained source and focused
test evidence, but its complete historical CDC certification was not established.
Neither that work nor this ADR certifies the ADR-0018 Unified target.

**Local successor (accepted 2026-11-29):**
[ADR-0015](../0015-local-portfolio-runtime-and-unified-market-data.md)
prospectively supersedes this ADR's Local Market Data
Outbox → Debezium → `marketdata.events` publication mechanism, dedicated
Market Data Connect cluster, multi-replica Projection and separate Streamer.
The historical context and #246–#251 implementation evidence are retained;
supersession is **not** a PASS of this ADR's unfinished CDC certification
(#245/#252–#254). This Local-only successor did not change the critical
Risk/Account CDC or Standard/Staging/Production contracts on 2026-11-29.
The later [ADR-0018](../0018-single-five-owner-topology-and-unified-market-data.md)
accepts one five-owner/Unified target across source and environment configurations.
It preserves environment-specific security policies and does not authorize deployment.
Implementation still requires separate authorization.

## Context and decision

Market Data is a non-critical, rebuildable projection under ADR-0010. The current polling
relays can publish the same pending batch concurrently, and timestamp/event-ID ordering
does not preserve Instrument Sequence. Keep the transactional projection and durable outbox,
but select Debezium CDC as the target publication mechanism instead of application polling.
Keep horizontally scalable projection replicas and use an independent distributed Kafka Connect
cluster for Market Data, reusing the existing Risk and Account connector conventions and tools
without sharing their worker group or internal Connect topics.

Market Data Publication Completeness permits at-least-once retries but not intentional omission
of committed publication intents. Normal publication preserves per-instrument sequence; physical
Kafka duplicates and stale retries are permitted. Monotonic Market Data Visibility must survive
streamer restarts and reconnects. Rebuilding the same projection history must reproduce the same
Instrument Sequence and business snapshot contents; a genuine history reset requires an explicit
identity boundary. These requirements do not introduce Kafka transactions or change Matching
authority or trading admission.

## Considered options

- Single Active Relay: simpler serialization, but application-owned failover and publication
  recovery remain necessary.
- Partitioned Relay: parallel publication, but application-owned partition assignment, fencing,
  and ordered recovery add complexity before a measured publication bottleneck exists.
- Debezium CDC: reuses the existing logical decoding and Connect recovery model. A dedicated
  PostgreSQL connector has one source task; capacity and recovery must be measured rather than
  assumed. Separate workers reduce coupling to critical connectors, but shared PostgreSQL and
  Kafka remain shared failure domains.

## Local scope and recovery decisions

The project is still in development and has no existing Market Data outbox records to migrate.
Design fresh Local initialization rather than a legacy-data backfill or dual-publisher cutover.
This does not authorize deletion of existing environments or relaxation of recovery requirements
after new publication intents have been committed.

Only Local implementation, configuration, and verification are in scope. Staging and
production are excluded. Use a fresh capture boundary established before the projection starts
creating publication intents. Replace polling with CDC as the only publication path; use an
append-only outbox without application-maintained publication markers. Keep CDC publication
recovery separate from projection rebuild. Resume an intact slot from its durable checkpoint;
if the slot or WAL is lost, use a controlled recovery from retained publication intents.
Protect shared PostgreSQL and critical services through a measured WAL budget and lag monitoring.
Disable automatic outbox cleanup until a durable CDC delivery watermark and safe retention
boundary are established, in accordance with the existing eventing-and-cqrs policy.

Reuse the existing MarketDataSnapshot wire contract where it can express the agreed history
identity. Instrument Sequence determines version order; generation timestamps are observation
metadata and are not ordering keys. The streamer can skip stale and duplicate complete snapshots
without waiting for intermediate versions, but the CDC publication contract still requires every
committed intent. Persist streamer-owned accepted snapshot state in PostgreSQL independently of
projection progress; Redis remains disposable. Run two dedicated Local Connect workers with
Debezium 3.6.0.Final and one PostgreSQL source task. Defer automatic outbox cleanup in the first
implementation slice.

## Rebuild and public visibility

Preserve immutable publication intents during a same-history projection rebuild. Reprocessing
the same Matching event must reproduce the same business snapshot and Instrument Sequence,
reuse the existing publication identity, and not overwrite or recreate its stored payload.
A genuine history reset is initially supported only in a fresh isolated Local test environment.

The streamer persists accepted complete snapshots before fan-out or Kafka offset acknowledgment.
Subscription bootstrap uses the durable latest accepted snapshots and hands off to live updates
without a gap or a regression. Retain the single streamer replica and Recreate strategy; streamer
scale-out is outside this decision. Network delivery is not an exactly-once contract.

Normal CDC failures use retry and checkpoint recovery. Lost slot or WAL requires a controlled
recovery from retained outbox records, not an automatic slot deletion or connector offset reset.
Do not change global WAL limits affecting Risk or Account without separate authorization.

## Verification boundaries

Use the agreed public seams: projection application service, PostgreSQL-to-Debezium-to-Kafka,
streamer Kafka consumer, gRPC subscription, and isolated Local Kubernetes public interfaces.
Extend existing JUnit, CDC integration, and Kubernetes verification owners. Prove atomic
projection/outbox writes, same-history replay, complete publication and normal per-instrument
order, task reassignment, broker leader change, streaming WAL resume, durable acceptance before
offset acknowledgment, monotonic restart/reconnect, and isolation from critical services.
Determine resource budgets through Local evidence. Exact startup, lost-slot recovery, and
subscriber bootstrap mechanisms must satisfy these contracts in the implementation spec.
No implementation, deployment, or issue publication is authorized by this design record alone.
