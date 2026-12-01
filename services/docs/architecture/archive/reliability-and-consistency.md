# Reliability and Consistency

**HISTORICAL — consolidated overview.** This former architecture summary
duplicates rules now owned by the cross-service
[Kafka contract](../../contracts/kafka-events.md),
[gRPC contract](../../contracts/grpc-apis.md), and
[consistency/recovery policy](../../platform/consistency-recovery-identity-and-errors.md).
Its compensation and state-progression principles are maintained in
[Eventing and CQRS](../eventing-and-cqrs.md). Keep this copy as a historical
navigation record, not as an independent live source or ADR-0012 completion claim.

This is the canonical target specification for reliability, consistency, and failure handling in
SimpleMatch's target architecture.

## Delivery model

The system assumes at-least-once delivery. Duplicate messages may occur during retry, failover, or
replay, so the promise is not "no duplicate message"; it is
"a duplicate does not produce a duplicate business effect." Every consumer therefore uses one or
more of:

- a processed-event or inbox record keyed by `event_id`;
- a unique key such as `(order_id, exec_id)`;
- a state-machine transition check; or
- an idempotent request identity for synchronous writes.

## Durable admission and publication

The first successful FIX acknowledgement means `risk-service` has committed the submission and its
outbox record in one local PostgreSQL transaction. The gateway must return `Rejected` for an
immediate risk failure rather than first acknowledging success.

The intended publication pattern is:

1. A service commits its business record and outbox record atomically.
2. Debezium observes the committed outbox change and publishes the integration event.
3. Consumers apply their own idempotent local transaction.

Matching uses a different durability path. `matching.commands` is its authoritative input journal.
ADR-0012 requires atomic Kafka publication of each command's complete output
set and its source next-offset. This accepted target is not implemented or
certified by the Phase 1 non-transactional publisher. That publisher sends
deterministic outputs through a preallocated ring, with idempotence and
`acks=all`. It commits only the highest contiguous fully acknowledged input
offset. A crash can replay and republish the same event. Critical consumers
deduplicate by `eventId` and a hash of the exact Kafka record value bytes.

Persistence consumes `matching.events` in its own group and permanently stores the inbox row,
immutable trade, both maker/taker fills, and projections in one PostgreSQL transaction. That store
serves audit and queries; Matching recovery never reads it.

## Synchronous dependency policy

Every outbound gRPC call has a deadline. Read operations may use a bounded, jittered retry for
transient transport failures. Write operations do not retry automatically unless the request carries
a stable idempotency identity and the receiver enforces it with a unique constraint or equivalent
state rule.

Circuit breakers fail fast after repeated dependency failures; bulkheads keep one unhealthy
dependency from exhausting all resources. Risk and reservation decisions fail closed. Read-only
market-data and query paths may intentionally degrade to a stale cache when their contract permits
it.

## State progression and compensation

An accepted order progresses through clear states such as `PENDING`, optional
`RISK_CHECKING`, `MATCHING`, and terminal `FILLED`, `CANCELLED`, `REJECTED`, or
`EXPIRED`. The state makes the durable admission boundary visible without claiming that matching has
already completed.

Cross-service work uses choreography rather than a distributed transaction. Each service reacts to
an event and emits its next event. A cancellation stops remaining quantity but does not undo a
completed execution. If a completed execution needs correction, that is an explicit compensating
business event, not a rollback of history. Failed downstream projection writes recover through retry
and replay, protected by the idempotency rules above.

Kafka durability settings, event identities, and retryable protocol errors are contract details.
This document defines the system-level consistency guarantees they must support.
