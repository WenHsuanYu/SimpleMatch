# Critical Matching Event Consumer Verification

This record captures repository-level verification for the critical
`matching.events` consumers tracked by issues #130, #131, and #132. It
supplements the Phase 1 remaining-work inventory; it does not replace the
repository-owned local production-like certification required before those
capabilities can be marked complete.

The current tests use PostgreSQL or mocks according to scenario ownership after the #202 cutover.
Earlier recorded H2 results remain historical. See the [cutover record](../plans/archive/h2-removal.md)
for the completed P2 PostgreSQL/component suites and separately recorded local FIX certification rerun.
This does not complete the deployed or aggregate #202 acceptance.

The historical Issue #202 plan selected a bounded **Persistence Pod restart**
after the first Matching recovery. It required a new Pod's Kafka next offsets
to match run-owned PostgreSQL durable progress plus one; a separate unit test
covered startup from stored offsets. Its requirement that another Persistence
replica retain the same Pod UID describes the earlier multi-replica topology.
ADR-0018's current Local overlay declares exactly one Persistence replica with
`Recreate`, so that second-replica predicate cannot be used for Local acceptance.
Current Local restart verification requires source-pinned evidence for the
singleton's replacement, durable offset recovery and critical readiness.
This historical record does not establish that such a live scenario has passed.

## Verification scope

Verification is performed through the application Interfaces that own each
consumer's durable business outcome. Tests use real local database Adapters when
transaction behavior is part of the contract and replace only true remote system
dependencies. Restart tests build application configuration from durable database
state instead of reconstructing in-memory status directly.

### Persistence

`MatchingEventPersistenceApplicationServiceTest` exercises the Persistence
application Interface with Flyway, PostgreSQL, JDBC,
and a real transaction manager. A simulated failure before transaction commit
proves that the final-event inbox, immutable trade, both order-fill legs, order
projections, and partition progress roll back together. Replaying an identical
committed event proves that permanent trade facts remain single-instance while
transport progress advances to the later Kafka offset.

`PersistenceMatchingEventProgressRestartTest` starts the consumer configuration
from durable progress and quarantine rows. It verifies that the next Kafka
position is reconstructed from the last processed offset and that an unresolved
quarantine restores both readiness state and the delivery controller's paused
offset. `PersistenceMatchingEventConsumerTest` verifies that a restored paused
offset is checked before the Persistence application transaction, so the inbox,
trade facts, projections, and progress cannot advance while operator recovery is
still required.

### Account

`FinalMatchingEventAccountAuthorityIntegrationTest` exercises the Account-owned
`FinalMatchingEventAccountCommand` Interface with the real Account Authority and
final-event inbox in one local transaction. Maker and taker fill effects are
applied exactly once, an IOC terminal outcome releases only unused buyer
authority, and a FOK terminal outcome releases the entire unused reservation.
An identical replay does not create a second lifecycle outbox effect.

`AccountFinalMatchingEventProgressRestartTest` reconstructs committed progress
and unresolved quarantine state from the Account database. The restored
quarantine is installed in both consumer status and the delivery controller.
`FinalMatchingEventAccountConsumerTest` verifies with the real Account
application transaction that the blocked offset is sought and paused before any
reservation effect, inbox write, progress update, or Kafka acknowledgement can
occur.

Account consumer status derives next Kafka positions, oldest-unprocessed age,
and quarantine state from one transport-progress Module. The Protobuf-to-Account
translation remains an Adapter at the external Seam, so Matching wire details do
not become part of the Account application Interface.

### QuickFIX Gateway

`FinalMatchingEventFixLifecycleIntegrationTest` verifies durable IOC, FOK,
rested, and expired FIX lifecycle intents through the final-event application
Interface. Stable event identity produces stable lifecycle execution identity,
and an identical replay does not create a second delivery intent.

`FinalMatchingEventFixAdmissionIntegrationTest` exercises the live admission
path from a FIX `NewOrderSingle`, through the Gateway WAL and Risk command
mapping, to a final `ORDER_RESTED` event. The Risk submission Adapter is the only
remote dependency replaced by the test. The canonical Risk/Matching order UUID
from the accepted command resolves the original FIX session, while the durable
FIX snapshot retains `O-<ClOrdID>` for FIX `OrderID(37)`.

`WalReplayCanonicalOrderIdentityIntegrationTest` exercises terminal accepted WAL
recovery through `WalReplayService`. It proves that restart reconstruction maps
the same canonical order UUID back to the owning FIX session and original
FIX-facing order snapshot without another Risk submission or reconciliation
request.

`QuickFixFinalMatchingEventProgressRestartTest` reconstructs committed progress
and unresolved quarantine state from Gateway-owned durable tables.
`FinalMatchingEventFixConsumerTest` verifies with the real FIX delivery
application transaction and JDBC delivery store that a restored quarantine
blocks before the event inbox, delivery intents, progress, or Kafka
acknowledgement can advance.

## Recovery Module design

`CriticalDeliveryController` remains the Module that owns in-place retry,
quarantine, paused-offset, and exact-offset recovery policy. Durable quarantine
Adapters provide unresolved positions during startup, and each consumer
configuration restores those positions before constructing the active consumer
Interface. Kafka consumers ask the controller whether a partition is already
blocked before entering their application transaction.

This keeps recovery behavior behind one small Interface. Persistence, Account,
and QuickFIX obtain Leverage from the same policy while context-specific SQL
remains local to each JDBC Adapter. The placement also preserves Locality:
restart semantics do not have to be reimplemented inside each application
transaction.

`CriticalConsumerProgressTracker` centralizes next-position, pending-record age,
and quarantine status behavior used by the three consumer-status Modules. It is
an internal Implementation detail rather than a new external Seam.

## FIX identity Module design

`OrderSessionRegistry` is the identity-correlation Module for Gateway session
state. Its Interface exposes accepted-order registration, session-aware ingress
lookup, cancellation registration, execution lifecycle operations, and final
order-state lookup. Its Implementation hides the distinction between the
canonical Risk/Matching UUID and the session-scoped FIX-facing `OrderID` index.

This placement gives live admission, final-event planning, legacy execution
projection, and WAL recovery Leverage from one identity policy. It also provides
Locality: identity derivation and correlation changes remain inside one Module
instead of being reproduced across callers. No additional external Seam or
single-Adapter indirection was introduced.

A FIX-facing order identifier is not interchangeable with the canonical
Risk/Matching order identifier. `OrderID(37)` remains `O-<ClOrdID>`, while the
canonical internal UUID includes FIX session identity, the Asia/Taipei trading
day, and the original `ClOrdID`. Session-aware lookup therefore prevents two
independent FIX sessions that reuse the same `ClOrdID` from sharing order state.

## Kubernetes configuration verification

The repository Kubernetes configuration now explicitly enables the final
Matching Event consumer for Account, Persistence, and QuickFIX. The application
resource defaults remain disabled, so repository deployment configuration must
opt into the critical consumer deliberately.

`KubernetesCriticalDelivery` and the shared verifier provenance checks own the
selected deployed behavior. They do not independently prove every rendered
ConfigMap enables its critical consumer; review the current manifests and use
actual deployed behavior for that requirement.

## Domain and architecture records

No `CONTEXT.md` change is required. This implementation does not introduce a new
domain term; it enforces existing order-identity, transaction, recovery, and
deployment requirements.

No ADR is required. The changes do not establish a new hard-to-reverse
architectural decision. They implement already accepted identity, partition
ordering, durable recovery, and deployment behavior.

## Current verification and outstanding integration duties

The Java owner suites test durable consumer progress, replay identity, quarantine and transaction ordering. The selected Kubernetes checks provide narrower deployed observations; they do not by themselves establish all rendered consumer settings or a complete current-source Local certification.

QuickFIX delivery remains at least once. Source-aligned deployed FIX session disconnect, resend and restart, PostgreSQL/Kafka failure recovery, and current five-partition acceptance must be assessed against the owning requirements. Gateway operational admission combines consumer readiness and Kafka endpoint observations without taking over Risk or Matching trading-identity authority. Issue closure or prior Hosted CI results cannot substitute for fresh complete Local verification evidence.

Previous CI runs and completion decisions are in the
[archived evidence record](archive/critical-matching-event-consumer-ci-record.md).
The retired Shell configuration-check disposition and its intentionally lost
coverage are tracked separately in the [S5 archived decision](../plans/archive/shell-test-reduction-s5.md).
