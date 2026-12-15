# FIX Gateway Contract

This is the contract for SimpleMatch's external FIX 4.4 boundary.

## Boundary and command flow

`quickfix-gateway` is the single Phase 1 FIX Acceptor. It validates and normalizes new-order and
cancel requests, records valid intent durably before submission to `risk-service`,
and maps Matching Events back to the owning FIX session. It never owns risk policy, routing, order
books, matching, account authority, or permanent trade storage.

| Client intent | FIX message | Internal boundary |
| --- | --- | --- |
| New order | `NewOrderSingle` (`35=D`) | Durable Gateway intent followed by authorized Risk admission and asynchronous `matching.commands` publication; submission may be deferred during an authorized database interruption |
| Cancel | `OrderCancelRequest` (`35=F`) | Durable Gateway intent followed by authorized Risk admission, or durable withdrawal of a demonstrably unsent intent owned by the same authenticated session |
| Execution/order update | outbound `ExecutionReport` (`35=8`) | Critical consumption of `matching.events` |
| Cancel rejection | outbound `OrderCancelReject` (`35=9`) | Risk or Matching terminal outcome mapped to the original session |

**Target contract (implementation pending):** a standard nonterminal
`PendingNew` may acknowledge successful PostgreSQL-independent durable receipt
before Risk submission. It does not mean Risk has accepted, reserved funds or
published a Matching command. Risk remains the authoritative admission journal;
Matching remains the authoritative execution source. A failed local write
cannot be acknowledged as durable receipt. Preserve stable report identities,
authenticated session ownership and protocol resend; do not add custom FIX
messages or tags. The existing successful-admission response timing is the
current implementation, not proof of the new receipt capability.

## Phase 1 session ownership

Phase 1 deploys exactly one Gateway replica with one configured set of FIX sessions. Existing
multi-replica StatefulSet and owner-routing artifacts are scale-out scaffolding, not evidence of
safe multi-owner operation. Distributed FIX ownership, standby promotion, and session-route
transfer require a future design and are not part of Phase 1 readiness.

The durable business idempotency key remains at least:

```text
SenderCompID + TargetCompID + TradingDay + MsgType + ClOrdID
```

Equivalent retransmission resolves to the same internal `commandId`; differing content for the same
identity is rejected as a conflict. A cancel has its own `ClOrdID` and references `OrigClOrdID`.
The Gateway accepts each client identity up to 64 characters; because the external `OrderID` is
`O-<ClOrdID>`, durable delivery state reserves 66 characters for that prefixed value.

## Admission state machine

The Gateway starts `PRE_OPEN` and owns these states:

| State | New order | Cancel | Meaning |
| --- | --- | --- | --- |
| `PRE_OPEN` | closed | closed | Startup, artifact installation, or recovery is incomplete. |
| `OPEN` | open | open | Full readiness passed and an operator opened admission. |
| `NEW_ORDERS_PAUSED` | closed | open at Gateway | Gateway allows cancellation ingress; Risk may still reject it before journal commit under the current CDC backpressure source gap. |
| `MARKET_INTERRUPTED` | closed | closed | Identity or market-state correctness is uncertain. |
| `CLOSED` | closed | closed | Terminal state for the trading session. |

Operators use:

```text
status
open
pause-new-orders
interrupt-market
close-day
```

Only `open` can enter `OPEN`, and every call repeats full readiness checks. Session close
automatically closes admission; a per-request session-time check prevents scheduler delay from
admitting late work. Matching continues draining already admitted commands. Recovery never
automatically reopens.

The table governs trading admission. The target permits bounded receipt without
Risk submission only for a trustworthy, explicitly authorized temporary
PostgreSQL interruption in a previously OPEN, still-valid trading session.
For that authorized interruption only, PostgreSQL-dependent progress may
be temporarily unavailable for receipt-only operation. It is not fresh
admission evidence. Other required source identity and integrity evidence
must remain valid; unknown or contradictory non-exempt evidence fails closed.
Manual pause, integrity interruption, unknown source authority and CLOSED
cannot authorize new buffered orders. Retain existing cancellation permissions.
Use one Gateway authority; do not introduce a second admission controller.
After recovery require current authority and operator OPEN where applicable
before releasing unsent new orders. Reconcile uncertain or already accepted
outcomes even when new submissions are prohibited.

Bind durable intent to its original trading session/day and business identity
before any external effect. Retransmission of a pending intent must reuse its
command ID; conflicting content must not create another intent. Serialize the
durable withdrawal of an unsent order against its first submission claim.
After a possible remote attempt, reconciliation is mandatory before any
terminal local disposition. Expiry limits new submissions and cannot erase
an accepted or uncertain Risk outcome. Runtime drain must not regress live
order state or race startup recovery. Storage, receipt authorization evidence,
capacity and expiry implementation remain subject to design review.

Retain the PostgreSQL append-only operational audit. The authorization
fact required for outage-independent receipt is recorded locally before
permission is granted, without audit replication or cross-store transactions.
Restrictive safety transitions cannot depend on an available audit writer.

## Operational readiness

ADR-0018 requires five Matching owners.
Gateway infrastructure adapters collect Risk, all five Matching owners, Kafka, and critical-consumer
status. Domain logic receives `RiskStatus`, `MatchingFleetStatus`, `CriticalConsumerStatus`, and
`KafkaStatus`, then derives `TradingSystemStatus` without importing Kubernetes or Kafka types.

Opening requires the exact trading session, artifact, command/event schema, Matching algorithm,
image identities, five partition owners, successful recovery, no quarantine, and acceptable lag.
Status silence over five seconds pauses new orders. A critical consumer's oldest pending record
warns at 30 seconds and pauses at 120 seconds. No market activity means no pending record and does
not degrade readiness. Artifact, session, schema, algorithm, or same-event/different-payload conflict
interrupts the market.

## Durable Matching Event delivery

In the accepted topology, the Gateway consumes all five `matching.events` partitions in its own critical consumer group. It
stores the raw-value hash in a durable inbox and creates one delivery intent for each affected order
leg.

```text
deliveryId = deterministic(eventId + recipientOrderId)
```

A trade normally creates a maker and a taker Execution Report. Each report has a stable `ExecID`
derived from the trade/leg identity. Inbox receipt and delivery intents commit before the Kafka
offset. A failed record is retried in place or quarantined; it is never skipped to a normal DLQ.

Production QuickFIX sequence numbers and outbound messages currently use a JDBC-backed durable MessageStore.
The target evaluates the native FileStore for outage-independent receipt and
same-owner resend, without dynamic switching between stores.
The delivery ledger answers which business reports must be delivered; the QuickFIX MessageStore
answers which FIX messages and sequence numbers exist. Network delivery is at least once because a
crash can make the sender uncertain whether the peer received a message. Retransmission preserves
the same business `ExecID` and FIX session resend semantics so the peer can deduplicate it.

## Execution-report mapping

| Internal outcome | FIX response | Required semantics |
| --- | --- | --- |
| Durable receipt pending Risk or Matching (target) | `ExecutionReport` | `ExecType=PendingNew`, `OrdStatus=PendingNew`; not proof of Risk acceptance |
| Order resting | `ExecutionReport` | `ExecType=New`, `OrdStatus=New`, current cumulative/leaves values |
| Partial trade leg | `ExecutionReport` | `ExecType=F` (`Trade`), `OrdStatus=1` (`PartiallyFilled`), stable `ExecID`, last/cumulative/leaves/average values |
| Full trade leg | `ExecutionReport` | `ExecType=F` (`Trade`), `OrdStatus=2` (`Filled`), stable `ExecID`, last/cumulative/leaves/average values |
| New-order rejection | `ExecutionReport` | `ExecType=Rejected`, `OrdStatus=Rejected`, stable reason |
| Successful cancel or expiry | `ExecutionReport` | `Canceled` or terminal status with original and current identities |
| Cancel rejection | `OrderCancelReject` | `ClOrdID`, `OrigClOrdID`, current `OrdStatus`, response type, reason, and text |

Maker/taker are Matching roles for one trade; Gateway maps each leg to the session that owns its
order. A repeated Matching Event with the same raw bytes creates no second delivery intent. The same
event identity with different bytes is quarantined and interrupts admission.

FIX 4.4 does not define `ExecType=1`; a partial trade is represented by the standard `Trade`
execution type together with `OrdStatus=1` and the cumulative, leaves, and average quantity fields.

## Compatibility

FIX 4.4 and [`FIX44.xml`](../../../config/quickfix/fix-spec/FIX44.xml) are the external baseline. FIX
anti-corruption mappers, Gateway WAL schema versioning, and WAL-to-Risk translation remain legitimate
long-lived boundaries even after repository v1 Protobuf migration seams are removed. A
counterparty-specific tag or session rule requires its own versioned dictionary/configuration and
certification; it cannot silently alter the baseline.
