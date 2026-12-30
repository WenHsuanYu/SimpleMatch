# FIX Gateway Contract

This is the contract for SimpleMatch's external FIX 4.4 boundary.

## Boundary and command flow

`quickfix-gateway` is the single Phase 1 FIX Acceptor. It validates and normalizes new-order and
cancel requests, records valid intent durably before submission to `risk-service`,
and maps Matching Events back to the owning FIX session. It never owns risk policy, routing, order
books, matching, account authority, or permanent trade storage.

| Client intent | FIX message | Internal boundary |
| --- | --- | --- |
| New order | `NewOrderSingle` (`35=D`) | Durable Gateway intent followed by authorized Risk admission and asynchronous `matching.commands` publication |
| Cancel | `OrderCancelRequest` (`35=F`) | Durable Gateway intent followed by authorized Risk admission for the original order owned by the authenticated session |
| Execution/order update | outbound `ExecutionReport` (`35=8`) | Critical consumption of `matching.events` |
| Cancel rejection | outbound `OrderCancelReject` (`35=9`) | Risk or Matching terminal outcome mapped to the original session |

**Owner decision (2026-12-16):** PostgreSQL-only Gateway persistence.
Native QuickFIX/J JDBC session and log stores share the Gateway-owned
PostgreSQL DataSource with the transactional intent schema. The normal
path remains synchronous. PostgreSQL unavailability stops new durable admission
and Risk submission; no receipt-only permission, deferred queue or local
withdrawal protocol. Risk remains the authoritative admission journal; Matching
remains the authoritative execution source. A failed or uncertain intent commit
must not permit a first RPC or claim successful receipt. Preserve the existing
nonterminal PendingNew semantics for uncertain Risk outcomes, stable report
identities, authenticated ownership and protocol resend.

## Phase 1 session ownership

Phase 1 deploys exactly one Gateway replica with one configured set of FIX sessions. Existing
multi-replica StatefulSet and owner-routing artifacts are scale-out scaffolding, not evidence of
safe multi-owner operation. Distributed FIX ownership, standby promotion, and session-route
transfer require a future design and are not part of Phase 1 readiness.

### FIX Session identity

The owner-approved identity follows the Taiwan securities exchange
connection identifier format. A business Client (securities firm) may own
multiple Accounts and multiple FIX Sessions. Each Account and FIX Session has
one owning Client. A FIX Session is a provisioned connection identity, not a TCP
connection, a natural person, an Account or a Trading Day. Reconnects use the
same identity and require authentication. FIX Sessions carry orders for their
owning Client; they do not own Accounts or have separate Account grants.
Business Client ownership administration remains separately gated by
[Client and Account Onboarding](../../../docs/plans/client-account-onboarding.md).

| Incoming FIX field | Required value or meaning |
| --- | --- |
| BeginString (8) | FIX.4.4 |
| SenderCompID (49) | Seven characters: market (T or O), four-character broker code of the firm/branch applying for the connection, two-character assigned FIX Socket ID |
| TargetCompID (56) | XTAI for T; ROCO for O |
| SenderSubID (50) | Four-character broker code of the firm/branch to which the actual order belongs, not a fixed connection component |

Use fixed-length uppercase ASCII letters/digits for the assigned broker and
socket codes (SimpleMatch naming constraint); do not parse them as numbers,
drop leading zeroes or admit unprovisioned identities. The QuickFIX/J acceptor
identity is only BeginString, exchange SenderCompID and broker TargetCompID,
e.g. `FIX.4.4:XTAI->T123401`. The sender/target roles reverse for inbound
messages. Do not configure SubIDs, LocationIDs or SessionQualifier as extra
session identity dimensions. Order-level Tag 50 can differ from the connection's
broker code. Before durable receipt or Risk submission, authenticate the
provisioned FIX Session, resolve its owning Client, verify that the actual
order broker code belongs to that Client and verify that Account(1) belongs to
the same Client. Unknown, unprovisioned or conflicting ownership fails closed.
Do not maintain per-session Account allowlists or implicitly grant cross-Client
access. The Account Service and Risk Service retain trading authority,
including limits and positions; Client ownership alone does not authorize
trading. Trading Query grants remain independent.

Use trusted, explicitly provisioned ownership facts. For Local verification,
an approved test configuration may establish the Client/broker/Account/session
relationships without implementing the full onboarding workflow. Do not
introduce a separate ownership authority, a per-order synchronous lookup to
PostgreSQL, or invent ownership from the submitted FIX message. Missing or
invalid ownership evidence fails closed.
Retain the original order's broker and session context for cancellation,
replay and report routing; same-Client membership alone does not permit
cancellation through a different originating FIX Session. The existing
Account(1) UUID remains the Account identity. The T/O mapping defines
identity syntax, not permission to enable a new market or trading product.

This supersedes the former arbitrary 64-character component/long composite
SessionID requirement. Retain native QuickFIX/J session routing and
JdbcStore/JdbcLog; prove distinct permitted identities have independent
sequences and messages. Preserve mTLS, authentication, account isolation,
sequence/resend and the existing delivery ledger. No daily or reconnect-based
sequence reset is introduced by this naming decision.

Reference: TWSE O-124-A10 / O-125-A10 FIX 4.4 manuals,
[official manual index](https://dsp.twse.com.tw/brokerManual/list).

The durable business idempotency key is shared with Risk:

```text
SenderCompID + TargetCompID + TradingDay + ClOrdID
```

Equivalent retransmission resolves to the same internal `commandId`; differing normalized content
or authenticated session for the same identity is rejected as a conflict. New orders and cancels
share this key space; a cancel has its own `ClOrdID` and references `OrigClOrdID`.
The Gateway accepts `ClOrdID` and `OrigClOrdID` up to 64 characters; because the external `OrderID` is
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

The table governs trading admission. PostgreSQL failure, unknown or stale
required source authority, and missing durable intent evidence fail closed.
There is no database-interruption exception or deferred admission mode.
Retain existing cancellation permissions when dependencies are healthy.
Use one Gateway authority. After recovery, reconcile uncertain or accepted
outcomes using the original identity, and require fresh complete readiness
and operator OPEN before resuming trading. Reconciliation may discover an
existing Risk outcome while admission is closed; it must not cause a new
trading effect before OPEN. An authoritative NOT_FOUND does not grant
submission permission or justify inventing a rejection. A loss of database access may
also prevent FIX session continuity until access returns.

Bind durable intent to its original trading session/day and business identity
before any external effect. Atomically commit original facts and possible-
submission claim before the first RPC. Retransmission must reuse its command
ID; conflicting content must not create another intent. Reconcile possible
submission against Risk before retry or terminal disposition. Retain accepted
and uncertain facts across restart and expiry. No transaction spans an RPC.

Retain the PostgreSQL append-only operational audit and its restricted grants.
OPEN records an approval with the actual closed gate before publishing permission,
revalidates readiness and records completion only after the actual transition.
Restrictive safety transitions cannot depend on an available audit writer.
Use one Boot-owned DataSource and transaction manager; no second persistent
intent resource. Do not infer atomicity between independent native FIX store
writes, Gateway transactions and network delivery merely from a shared database.

## Operational readiness

ADR-0022 requires the full selected Matching fleet.
Gateway infrastructure adapters collect Risk, all selected Matching owners, Kafka, and critical-consumer
status. Domain logic receives `RiskStatus`, `MatchingFleetStatus`, `CriticalConsumerStatus`, and
`KafkaStatus`, then derives `TradingSystemStatus` without importing Kubernetes or Kafka types.

Opening requires the exact trading session, artifact, command/event schema, Matching algorithm,
image identities, all selected partition owners, successful recovery, no quarantine, and acceptable lag.
Status silence over five seconds pauses new orders. A critical consumer's oldest pending record
warns at 30 seconds and pauses at 120 seconds. No market activity means no pending record and does
not degrade readiness. Artifact, session, schema, algorithm, or same-event/different-payload conflict
interrupts the market.

## Durable Matching Event delivery

In the accepted topology, the Gateway consumes all selected `matching.events` partitions in its own critical consumer group. It
stores the raw-value hash in a durable inbox and creates one delivery intent for each affected order
leg.

```text
deliveryId = deterministic(eventId + recipientOrderId)
```

A trade normally creates a maker and a taker Execution Report. Each report has a stable `ExecID`
derived from the trade/leg identity. Inbox receipt and delivery intents commit before the Kafka
offset. A failed record is retried in place or quarantined; it is never skipped to a normal DLQ.

Production QuickFIX sequence numbers, outbound messages and logs use native
JdbcStore/JdbcLog. Retain these on the same Gateway-owned PostgreSQL DataSource;
no FileStore/FileLog switch or second persistent store is planned.
The delivery ledger answers which business reports must be delivered; the QuickFIX MessageStore
answers which FIX messages and sequence numbers exist. Network delivery is at least once because a
crash can make the sender uncertain whether the peer received a message. Retransmission preserves
the same business `ExecID` and FIX session resend semantics so the peer can deduplicate it.

## Execution-report mapping

| Internal outcome | FIX response | Required semantics |
| --- | --- | --- |
| Risk accepted pending Matching, or uncertain Risk submission | `ExecutionReport` | `ExecType=PendingNew`, `OrdStatus=PendingNew`; an uncertain response is not proof of Risk acceptance |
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
anti-corruption mappers, Gateway durable intent storage, and intent-to-Risk translation remain legitimate
long-lived boundaries even after repository v1 Protobuf migration seams are removed. A
counterparty-specific tag or session rule requires its own versioned dictionary/configuration and
certification; it cannot silently alter the baseline.
