# Critical Matching Event Consumer Verification

Verify durable consumption of `matching.events` by Trade Ledger, Account and
QuickFIX Gateway. For Local
Trade Ledger replacement, require the singleton Recreate Pod to recover the
Kafka next offset from its durable PostgreSQL progress plus one, preserve
business state and restore critical readiness.

## Verification scope

All three Matching consumers require a `KafkaMatchingReadCursor.ReadPosition`
from the verified ordered-read boundary (#349). The cursor verifies the Kafka
topic instance, selected topology and retained source, pins the source
identity in each service's PostgreSQL store, and seeks to the durable next
offset on assignment. An ahead group offset is not restart authority. Visible
`read_committed` records may cross physical offset holes; an unpinned legacy
checkpoint or different topic instance fails closed. The application
transaction owns the inbox, local business effects and verified predecessor
compare-and-set. It permits an exact retry of the same last event with matching
payload bytes, but rejects a stale or conflicting checkpoint.

Each listener uses manual immediate synchronous Kafka acknowledgement after
PostgreSQL commit, then advances the in-memory cursor. An uncertain ACK
invalidates read authority and propagates to the container-stopping error
handler, outside business quarantine handling. Recovery requires verified
assignment from PostgreSQL; it does not infer success from a Kafka group
offset or telemetry.

The owner suites exercise real Kafka records, PostgreSQL and transaction
boundaries. Listener integration tests use actual Spring Kafka containers;
focused application and fault tests also call the listener or transaction
directly with a real broker-derived read position. The latter isolate the
specified seam and do not prove deployed container recovery. Restart
configuration tests restore persisted progress observations and quarantine;
they do not establish verified source authority until assignment.

### Trade Ledger

`MatchingEventPersistenceServiceTest` exercises real broker-derived
positions and PostgreSQL transactions, including concurrent exact-event
claims, replay at a later offset, stale proof rejection and fail-closed source
pinning. The same trade and both fill facts remain single-instance.

`TradeLedgerMatchingEventProgressRestartTest` starts the consumer configuration
from durable progress and quarantine rows. `KafkaMatchingEventConsumerTest`
uses a real listener, broker and restricted PostgreSQL runtime to verify
committed-only history across physical holes, rollback of inbox, trade, fills,
projections and progress on a checkpoint SQL failure, replay, duplicate and
payload conflict. Stopped owner repair rejects the wrong consumer or offset
and preserves the source pin, durable checkpoint and quarantine evidence.
After restart, a transient checkpoint failure rolls back and retries the same
offset successfully. Transaction gates independently observe rollback and
database commit before the broker next-offset acknowledgement. An invalid Kafka key
creates durable quarantine; a later record on that partition remains blocked,
and new work on a healthy partition commits after quarantine. Restart preserves
that isolation. A rejected quarantine insert stops the actual listener,
invalidates read authority and leaves the failed record unacknowledged.
A separate listener-boundary ACK exception verifies committed
facts, invalidated read authority, no business quarantine, verified reseek and
subsequent synchronous ACK; it is not a network-disconnect test.

### Account

`FinalMatchingEventAccountAuthorityIntegrationTest` exercises the Account-owned
`MatchingEventHandler.applyVerified` interface with broker-derived
read positions, real Account Authority and final-event inbox in one local
transaction. Maker and taker fill effects are applied exactly once, an IOC
terminal outcome releases only unused buyer
authority, and a FOK terminal outcome releases the entire unused reservation.
An identical replay does not create a second lifecycle outbox effect.

`AccountFinalMatchingEventProgressRestartTest` reconstructs committed progress
and unresolved quarantine state from the Account database. The restored
quarantine is installed in both consumer status and the delivery controller.
`KafkaMatchingEventConsumerTest` verifies committed-visible history and
seek from the durable checkpoint despite an ahead group offset, with real
listener, broker and Account transactions. A healthy partition commits newly
published work after another partition enters quarantine. Focused direct
listener tests use real broker records and a real transaction to verify
reservation effects before synchronous commit in a test ACK callback,
restored quarantine seek/pause, invalid transport identity and
reservation-state disagreement. A real broker re-poll at the failed offset
verifies the bounded retry and immediate seek before pause on exhaustion.
`MatchingEventServiceTest` retains exact replay,
concurrent inbox claims, stale proof and conflict rejection, and atomic
source pinning. Application-only effect tests do not certify listener ACK.

Account consumer status derives next Kafka positions, oldest-unprocessed age,
and quarantine state from one transport-progress Module. The Protobuf-to-Account
translation remains an Adapter at the external Seam, so Matching wire details do
not become part of the Account application Interface.

### QuickFIX Gateway

`FinalMatchingEventFixLifecycleIntegrationTest` verifies durable IOC, FOK,
rested, and expired FIX lifecycle intents through the final-event application
interface with broker-derived read positions. Stable event identity produces
stable lifecycle execution identity, and an identical replay does not create
a second delivery intent.

`FinalMatchingEventFixAdmissionIntegrationTest` exercises the live admission
path from a FIX `NewOrderSingle`, through the Gateway durable intent store and Risk command
mapping, to a final `ORDER_RESTED` event read from a real Kafka broker. Risk
submission is replaced by a capturing adapter; the final event is applied
directly to the verified application transaction, not sent over a FIX socket.
The canonical Risk/Matching order UUID from the accepted command resolves the
original FIX session, while the durable
FIX snapshot retains `O-<ClOrdID>` for FIX `OrderID(37)`.

`services/quickfix-gateway/src/integrationTest/java/com/simplematch/quickfixgateway/wal/WalReplayCanonicalOrderIdentityIntegrationTest.java` exercises terminal accepted intent
recovery through `DurableIntentReplayService`. It proves that restart reconstruction maps
the same canonical order UUID back to the owning FIX session and original
FIX-facing order snapshot without another Risk submission or reconciliation
request.

`QuickFixFinalMatchingEventProgressRestartTest` reconstructs committed progress
and unresolved quarantine state from Gateway-owned durable tables.
`FinalMatchingEventFixConsumerTest` verifies real listener rollback, stopped
owner repair followed by fresh context replay,
PostgreSQL commit before synchronous Kafka ACK, committed visibility across
physical holes, and durable seek despite an ahead group offset. Its focused
application tests verify exact retries, concurrent inbox claims, conflicting
payloads, and rejected source pins. An invalid key creates durable quarantine;
after restart another partition commits new work while the blocked partition
cannot advance. A direct listener ACK exception verifies invalidated read
authority, no business quarantine and verified reseek to committed PostgreSQL
progress; it does not simulate a network outage.

## Recovery Module design

`CriticalDeliveryController` owns bounded same-offset business retries and
durable quarantine. A successful retry clears the pending failure; exhaustion
persists quarantine before the listener seeks to the failed offset and pauses
only that partition using the native Kafka consumer. The same-poll guard
prevents already fetched successors from entering the application transaction.
Startup restores unresolved durable positions. Healthy partitions can continue.
All backward seeks are checked against the verified read boundary. A failed
quarantine write, failed seek or pause, lost authority, or uncertain ACK
invalidates the cursor and propagates to the native container-stopping error
handler. An uncertain ACK does not create business quarantine.

The pinned Spring Kafka 4.2.1 `DefaultErrorHandler` and `SeekUtils` do not
provide equivalent recovery: successful recovery excludes the failed record
from subsequent seeks even with `commitRecovered=false`, seek exceptions are
logged without propagation, and failed recoverers reset retry tracking by
default. Native transport operations and the stopping handler are retained
with the small existing business policy. No live resume facade is used.

Manual quarantine recovery requires the following existing durable boundary:

1. Keep Gateway admission closed and stop the affected service runtime entirely.
   Identify the unresolved row, verify the original Kafka topic instance
   against the durable source pin and confirm the failed record is retained
   at its exact offset. Correct the cause without rewriting source history
   or advancing the checkpoint.
2. An explicitly authorized database owner/operator performs the existing
   `QUARANTINED` to `RECOVERED` transition, setting the recovery timestamp
   and matching the full key (consumer name, topic, partition and offset)
   and current `QUARANTINED` status. Require exactly one affected row.
   Preserve the recorded identity, fingerprint, reason and source progress.
   Do not infer operator authorization from application runtime grants.
3. Restart the service from durable state. Fresh verified assignment seeks
   to PostgreSQL's durable next offset, including when the failed visible
   record follows a physical offset gap. Confirm successful application and
   synchronous ACK before considering recovery complete. Admission requires
   its independent current evidence and explicit operator OPEN.

The owner tables are `persistence.matching_consumer_quarantines`
(`persistence-matching-events`),
`account_service.matching_event_consumer_quarantines`
(`account-final-matching-events`), and
`quickfix_gateway.matching_consumer_quarantines`
(`quickfix-final-matching-events`). A repeated failure at a recovered row
collides with its existing key; failure to persist quarantine stops the
runtime. It does not overwrite recovered history. The integration fixtures
exercise owner-authorized repair after context shutdown; they do not
establish access to any deployed operator credentials.

`CriticalConsumerProgressTracker` centralizes next-position, pending-record age,
and quarantine status behavior used by the three consumer-status Modules. It is
an internal Implementation detail rather than a new external Seam.

## FIX identity Module design

`OrderSessionRegistry` retains Gateway session context under the committed
canonical Risk/Matching UUID. Live admission and intent recovery pass that UUID
from the durable PostgreSQL entry; the registry does not derive it or maintain
FIX-facing reverse indexes. Session-aware lookup still verifies ownership,
and final delivery updates the current FIX order status after marking the
durable intent sent. Cancel correlation is retained in the durable intent and
delivery context, not in an additional in-memory state.

A FIX-facing order identifier is not interchangeable with the canonical
Risk/Matching order identifier. `OrderID(37)` remains `O-<ClOrdID>`, while the
canonical internal UUID includes FIX session identity, the Asia/Taipei trading
day, and the original `ClOrdID`. Session-aware lookup therefore prevents two
independent FIX sessions that reuse the same `ClOrdID` from sharing order state.

## Kubernetes configuration verification

The repository Kubernetes configuration now explicitly enables the final
Matching Event consumer for Account, Trade Ledger, and QuickFIX. The application
resource defaults remain disabled, so repository deployment configuration must
opt into the critical consumer deliberately.

`tests/kubernetes` (`BackendAcceptanceKubernetesTest`) and the shared verifier provenance checks own the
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

The retained client observes the original pending and independently selected
final ExecutionReports after Gateway replacement by requesting their exact
sequence numbers and checking ExecID, PossDup and OrigSendingTime on the wire.
The retry must preserve the original order body and advance its FIX sequence;
a correlated heartbeat and independent PostgreSQL state comparisons establish
continued processing without duplicate business effects. After Matching
recovery, cancellation must return the original order's terminal FIX report
and agree with the durable delivery and Kafka event. These assertions run
directly, not through verification-generated JSON receipts.
