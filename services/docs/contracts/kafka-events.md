# Kafka Event Contracts

This is the contract for cross-service Kafka records under ADR-0018 and ADR-0022. Use owning GitHub Issues and current source to determine implementation status.

## Delivery model

Risk publishes Matching Commands through its transactional outbox after durable admission.
Matching consumes one explicitly assigned partition and publishes Matching Events directly from its
output publisher. Kafka delivery is at least once: a crash may repeat a record, but deterministic
identity and consumer-owned durable inboxes prevent duplicate local business effects.

The retired `orders.commands` Gateway publication is not a production path. The target also removes
`market-reference.snapshots` and `market-reference.routing-policies`; Risk and Matching load the
same approved file rather than consume runtime Market Reference topics.

## Topic catalogue

| Topic | Partition/key rule | Producer | Consumers | Purpose |
| --- | --- | --- | --- | --- |
| `matching.commands` | Selected 5 or 15 fixed partitions; explicit artifact route; key=`commandId` | `risk-service` outbox | exactly one `matching-N` per partition | New order, cancel, Open Barrier, and Close Barrier inputs |
| `matching.events` | Selected 5 or 15 fixed partitions aligned to input; raw 32-byte key=`eventId` | `matching-N` | Trade Ledger, Account, QuickFIX, Trading Query, Market Data | Deterministic order and trade lifecycle facts |
| `account.lifecycle` | key=`accountId` | `account-service` outbox | Trading Query and other authorized account/audit projections | Reservation authority outcomes and source-owned daily capacity snapshots |

The record key supports tracing and producer behavior; it does not choose Matching ownership.
`risk-service` and `matching-N` set the numeric partition explicitly from the approved artifact and
pod ordinal. A `matching.events` consumer must verify that the actual Kafka record partition equals
the `partitionId` carried by the event before it applies a downstream state transition. Consumers
must not infer total order across partitions.

Market Data consumes `matching.events` directly and serves PostgreSQL-committed
last-trade, top-five price levels and full-depth totals over bounded gRPC streams.

## Matching Command envelope

`MatchingCommand` has stable common metadata and one of these command types:

- `NEW_ORDER`
- `CANCEL_ORDER`
- `TRADING_DAY_OPEN_BARRIER`
- `TRADING_DAY_CLOSE_BARRIER`

Every command carries at least:

```text
schemaVersion
commandId
tradingDay
tradingSessionId
artifactId
partitionId
commandType
```

Order commands additionally carry the normalized order identity, account, instrument, side,
quantity, price semantics, and time-in-force required by Matching. `commandId` is created from the
durable ingress idempotency boundary and survives FIX, outbox, and Kafka redelivery. A repeated
business command never receives a fresh identity.

An Open Barrier appears after the final artifact is approved and loaded. It records the trading
session, artifact, partition, Matching algorithm version, event-schema version, identity version,
and pinned image digest. It defines the replay baseline. A Close Barrier is placed after Gateway
admission closes and Risk has drained prior admitted commands; it expires remaining ROD orders and
closes that partition deterministically.

## Matching Event envelope

`MatchingEvent` has stable common metadata and one of these Phase 1 event types:

- `ORDER_RESTED`
- `TRADE_EXECUTED`
- `ORDER_CANCELLED`
- `ORDER_EXPIRED`

Every event carries at least:

```text
schemaVersion
eventId
tradingDay
tradingSessionId
artifactId
partitionId
commandId
sourceInputOffset
outputIndex
eventType
```

`eventId` is the canonical 20-byte composite key `CommandID (16-byte big-endian UUID) || OutputIndex (4-byte big-endian uint32)` on the Protobuf wire. The `matching.events` Kafka key is the same 20-byte value. Lowercase 40-character hexadecimal text is only a rendering for logs, JSON, diagnostics, and test vectors; the Kafka key is not UTF-8 hexadecimal text.

`TRADE_EXECUTED` reuses its 20-byte `eventId` directly as `TradeIdentity` (no separate hashed `tradeId` or `matchIndex`), and carries venue, symbol, aggressor side, one 64-bit whole-share quantity, one 64-bit price in 1/10,000 TWD units, and complete maker/taker legs. Trade quantity and trade price have one source of truth at the trade level. Each leg carries order identity, account identity, side, cumulative filled quantity, remaining quantity, average price, and explicit resulting state. One trade event therefore creates one immutable trade and two order-fill legs downstream.

Maker and taker are roles for one trade. The maker was already resting in the book; the taker is the incoming order that removed resting liquidity. The aggressor side is the taker's side for that trade. Either role may be buy or sell, and a partially matched incoming order may later rest and become a maker.

## Deterministic composite identity

`outputIndex` starts at zero for every command and counts all externally published events in the exact order produced by the single Matching core. It is not a Kafka offset or physical ring slot.

`eventId` uses one normative 20-byte binary layout, where `commandId[16]` is the raw 16-byte big-endian UUID representation and `uint32be(outputIndex)` is a four-byte big-endian unsigned integer (`outputIndex >= 0`):

```text
eventId = commandId[16] || uint32be(outputIndex)
tradeId = eventId   // for TRADE_EXECUTED
```

Event type is deliberately absent from `eventId`: if replay assigns a different payload to the same command output slot, consumers must detect a deterministic violation via `payloadSha256` instead of accepting a second identity. Kafka source topic/partition/offset is also absent from identity and remains trace metadata.

Known composite key vectors:

| Identity | Command | Output index | Lowercase hexadecimal rendering |
| --- | --- | ---: | --- |
| event | `0198a001-0000-7000-8000-000000000001` | 0 | `0198a00100007000800000000000000100000000` |
| event / trade | `0198a001-0000-7000-8000-000000000002` | 0 | `0198a00100007000800000000000000200000000` |
| event | `0198a001-0000-7000-8000-000000000003` | 0 | `0198a00100007000800000000000000300000000` |
| event | `0198a001-0000-7000-8000-000000000005` | 0 | `0198a00100007000800000000000000500000000` |

## Raw-value fingerprint

Every critical consumer computes:

```text
payloadSha256 = SHA-256(exact Kafka record value bytes)
```

The hash is not embedded in the record value. Consumers hash the raw bytes before parsing and store
the result beside `eventId` in their inbox. They do not parse and reserialize to compute it.

| Inbox observation | Result |
| --- | --- |
| New event ID | Apply the local transaction and save ID/hash. |
| Same event ID and same hash | Safe duplicate; no second business effect. |
| Same event ID and different hash | Deterministic violation; quarantine and interrupt. |

The producer uses one pinned C++ binary, schema, and deterministic serializer for the complete
trading session. The event value contains no wall-clock publication timestamp, random value, or
self-checksum. Operational age uses Kafka record append metadata, not a nondeterministic business
payload field. Protobuf maps are excluded from these records.

Deterministic Protobuf serialization is a repeatability mechanism for the pinned native producer;
it is not a canonical cross-version or cross-language serialization format. Cross-language
interoperability is verified by passing exact C++ record values into Java contract and critical
consumer seams, not by requiring Java serialization to reproduce the C++ bytes.

## Matching publication and input commit

ADR-0012 requires the complete output set of one command and the source
next-offset to commit atomically within Kafka. This target is not implemented
or certified by the non-transactional Phase 1 publisher described below.
Its event ACK and independent input offset commit are retained implementation
semantics, not proof of the accepted atomic publication requirement.

The Matching core writes events to the output ring followed by an internal
`CommandOutputCompleted` marker containing the command, input offset, and output count. The marker
is not published to Kafka and has no event identity.

The publisher enables idempotence and `acks=all`, sends every event to the same numeric output
partition carried by the final record, and tracks ACKs by input offset. An input becomes completed
only after all its outputs are ACKed. The offset coordinator commits only the highest contiguous
completed input offset; it never jumps across a missing ACK. Graceful shutdown drains rings, waits
for ACKs, and performs a final synchronous commit.

A crash before input commit may repeat events. Producer idempotence handles retry inside one
producer session; deterministic event identity and downstream inboxes handle replay across process
sessions. The retained Phase 1 implementation does not claim Kafka record-level
exactly-once publication and does not use Kafka transactions. This remains
insufficient for ADR-0012 until source-aligned atomic publication evidence passes.

For deterministic replay, the same original Matching Commands, original source offsets, pinned
trading session, Artifact identity, schema version, identity version, Matching algorithm, and image
must reproduce the same ordered `{key, partition, value}` records byte for byte. The source offset is
trace metadata but remains part of the event value, so replay uses the original retained command
record and its original offset.

## Consumer criticality

| Consumer | Policy |
| --- | --- |
| Trade Ledger | Critical. Inbox/hash, immutable trade, two fills, and projections commit in one PostgreSQL transaction before offset commit. |
| Account | Critical. Inbox/hash, reservation/account transition, and lifecycle outbox commit atomically before offset commit. |
| QuickFIX | Critical. Inbox/hash and per-order delivery intents are durable before offset commit; delivery uses stable FIX identity and retry/quarantine. |
| Trading Query | Non-critical for trading admission. Matching Events and Account lifecycle facts populate Trading Query-owned PostgreSQL read models; durable progress and replay are required for correct responses. |
| Market Data | Non-critical for trading admission. PG commit precedes Kafka ACK. Gaps, incomplete history, and identity conflicts fail closed in the Market Data consumer. |

A critical consumer validates schema, deterministic identity, raw Kafka key, and Kafka partition
before applying the local transaction. It never skips a failed earlier record to process a later
record in the same partition. Unknown schema, identity conflict, key mismatch, partition mismatch,
or same-ID/different-payload evidence is quarantined. Ordinary PostgreSQL or consumer lag produces
backpressure rather than a business rejection or DLQ.

## Current Matching topic profile

ADR-0022 selects five Local and fifteen Staging/Production Matching partitions. Both topics must match the selected count in actual broker metadata.

The Local Matching topics use:

```text
partitions=5
replication.factor=3
min.insync.replicas=2
cleanup.policy=delete
retention.ms=30 calendar days
unclean leader election=false
automatic topic creation=false
```

Producers retain `acks=all` and idempotence. Neither topic is compacted.
Local retains RF3 and minISR2 for certification. External topic provisioning and live capacity remain unverified.
Local topic provisioning is defined in the [Kubernetes KRaft manifest](../../../deploy/k8s/components/local-infra/kafka-kraft.yaml)
and selected Local overlay; the actual partition, ISR, recovery, retention and capacity evidence
belongs to the current disposable Kubernetes owner. The
[Matching Kafka durability profile](../../../docs/reference/kafka-matching-durability-profile.md)
documents the executable five-partition Local configuration. Source configuration
alone does not certify the Local runtime.

## Evolution and compatibility

SimpleMatch has no external production history, but ADR-0018 preserves the existing
Matching command/event wire values, topic identities, artifact routing and replay
invariants unless a separate requirement explicitly authorizes a change.
Within one trading session,
schema, identity algorithm, Matching algorithm and image digest remain immutable.
Any authorized new version starts only with a later Open Barrier after all
producers and critical consumers support it. Historical replay uses the
original image and retained source records.
