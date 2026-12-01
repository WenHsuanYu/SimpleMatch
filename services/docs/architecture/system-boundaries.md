# System Boundaries

This is the target specification for SimpleMatch topology, ownership, and the end-to-end
trading flow under [ADR-0018](../../../docs/adr/0018-single-five-owner-topology-and-unified-market-data.md).
The five-owner Unified Market Data target is not yet fully implemented or certified. Check the
owning GitHub Issues and current-source evidence for execution state. The
[Phase 1 inventory](../../../docs/status/archive/phase-1-capability-inventory.md) is retained history.

## Phase 1 Trading Release boundary

The **Phase 1 Trading Release** is the first complete pre-release trading-system boundary. This term
is distinct from numbered implementation phases such as “Phase 1: Consolidate build and dependency
policy” in the refactor plan.

The release supports every eligible XTAI and ROCO regular-board common stock during continuous
trading, TWD only, and all six limit/market plus ROD/IOC/FOK combinations. It includes the complete
FIX admission, Account reservation, deterministic Matching, durable lifecycle delivery, permanent
trade/fill storage, market-data streaming, query/read-model, operational admission, Kubernetes
deployment/security, certification, and pre-release cleanup paths.

A projection or query capability may be non-critical to order admission and Matching without being
optional for release completion. The excluded market products and business capabilities are listed
in the [archived Taiwan event-driven refactor plan](../../../docs/archive/taiwan-event-driven-refactor-plan.md#out-of-scope).

## Planes and ownership

- The **business data plane** carries synchronous FIX-to-Risk admission and ordered Kafka Matching
  Commands and Events.
- The **operational control plane** carries the approved daily artifact, Kubernetes ownership,
  readiness, session time, operator commands, and admission state. It stays outside the native
  Matching core.
- **Market Reference** is an offline builder. It produces one approved immutable artifact per
  Asia/Taipei trading day and is not deployed as a runtime service.
- `matching-engine` is the native C++ owner of deterministic price-time order books. Java services
  own protocol, admission, account, persistence, projection, and operational boundaries.
- PostgreSQL is authoritative for service-owned account, admission, trade, delivery, inbox, and
  projection state. Kafka `matching.commands` is authoritative only for reconstructing Matching's
  in-memory order books.

## Offline Market Reference flow

```mermaid
flowchart LR
  TWSE[TWSE official sources] --> Builder[offline Market Reference builder]
  TPEx[TPEx official sources] --> Builder
  Rules[versioned Phase 1 rules] --> Builder
  Previous[previous approved artifact] --> Builder
  Builder --> Candidate[D-1 candidate and diff]
  Candidate --> Final[trading-day final artifact]
  Final --> Approval[operator approval report]
  Approval --> Delivery[immutable ConfigMap or OCI data image]
  Delivery --> Risk[risk-service]
  Delivery --> Matching[matching-0 through matching-4]
```

The final artifact contains `metadata`, normalized `marketRules`, `marketSnapshot`, and
`routingPolicy`. It covers every Phase 1 eligible XTAI and ROCO regular-board common stock, assigns
each eligible instrument exactly once, and identifies the exact file bytes by trading day and
SHA-256. Risk and all Matching owners load the same mounted path at startup. Missing, stale,
partial, oversized-without-OCI, or mismatched artifacts fail closed.

## Runtime trading flow

```mermaid
flowchart LR
  Client[FIX client] --> Gateway[single quickfix-gateway]
  Gateway -. synchronous gRPC .-> Risk[risk-service]
  Risk --> Commands[(matching.commands, five partitions)]
  Commands --> Fleet[matching-0..4]
  Fleet --> Events[(matching.events, five partitions)]
  Events --> Persistence[persistence]
  Events --> Account[account-service]
  Events --> Gateway
  Events --> UMD[Unified Market Data]
  UMD --> MarketClients[market-data gRPC clients]
```

The Gateway normalizes FIX, durably records ingress intent, and submits synchronously to Risk. Risk
owns validation, account reservation orchestration, durable admission, the explicit artifact/route
pair, and outbox publication. New-order and cancel commands enter the partition selected by the
artifact; Open and Close Barriers are written once to every partition.

`matching-N` explicitly owns partition `N`; Kafka group rebalance never moves it elsewhere. The
single-writer core owns at most 400 instrument order books and emits deterministic Matching Events.
Persistence, Account, and QuickFIX are independent critical consumers. Unified Market Data is
rebuildable, source-backed, and non-critical for trading admission.

## Runtime service landscape

| Capability | Runtime | Target responsibility |
| --- | --- | --- |
| Offline Market Reference builder | Repository CLI/tool | Official-source acquisition, validation, stable routing, canonical artifact, and approval evidence |
| `quickfix-gateway` | Java, Spring, QuickFIX/J; one Phase 1 replica | FIX sessions, durable ingress, synchronous Risk submission, durable execution delivery, and operational admission |
| `risk-service` | Java, Spring | Artifact validation, order/cancel admission, Account reservation orchestration, and `matching.commands` outbox |
| `account-service` | Java, Spring | Daily notional-limit, position and reservation authority, with critical Matching Event application; not a general cash-ledger or settlement owner |
| `matching-engine` | Native C++; five fixed owners | Partition-owned deterministic order books, replay, and Matching Event publication |
| `persistence` | Java, Spring | Permanent immutable trades, order-fill legs, order projections, and critical inbox |
| Unified Market Data | Java, Spring; one target replica | Source-backed snapshots in its own PostgreSQL schema and bounded gRPC publication |
| `query-service` | Java, Spring | Required read-only PostgreSQL projection API for order, execution, account-summary, and active-market-reference views; the optional legacy Redis cache is disabled for current Local business reads |

Market Reference is not a target runtime service. The offline
`tools/market-reference-builder` owns normalization and validation; Risk and Matching consume the
approved daily artifact. There is no runtime database, outbox, connector, or Market Reference
topic.

## Operational admission

The single Gateway owns the Phase 1 admission state machine but receives technical facts through
adapters rather than importing Kubernetes or Kafka types into domain logic.

```text
RiskStatus
MatchingFleetStatus
CriticalConsumerStatus
KafkaStatus
        |
        v
TradingSystemStatus
        |
        +-- OPEN_ELIGIBLE
        +-- PAUSE_REQUIRED
        +-- INTERRUPT_REQUIRED
```

`open` requires all five Matching owners, the exact artifact/session/schema/algorithm identities,
complete recovery, no quarantine, and critical-consumer health. Ordinary unavailability or lag
pauses new orders while Gateway cancellation ingress remains eligible
(Risk CDC backpressure may still reject pre-journal cancellation; see
[the current source gap](../platform/gateway-admission-operations.md)).
Identity or deterministic-payload conflict
interrupts both. Recovery never reopens automatically.

## Interaction rules

| Boundary | Interaction | Rule |
| --- | --- | --- |
| FIX client -> Gateway | FIX 4.4 | Normalize protocol fields and preserve FIX business identity before Risk submission. |
| Gateway -> Risk | gRPC unary | Acknowledge durable admission only after Risk's local outcome commits. |
| Risk -> Matching | Kafka `matching.commands` | Publish stable command identity to one explicit partition; never default-route or recompute recovery routes. |
| Matching -> downstream | Kafka `matching.events` | Publish deterministic at-least-once results; consumers own durable idempotency. |
| Risk <-> Account | gRPC unary | Use durable idempotency and never hold a cross-service database transaction. |
| Gateway adapters -> operational APIs | Kubernetes, Kafka, internal status | Translate technical facts into domain status; do not create a second command path. |
| Unified Market Data -> clients | gRPC streaming | Bootstrap from committed snapshots, then deliver bounded live updates without gating trading admission. |

Wire fields and topic rules belong in the [Kafka contract](../contracts/kafka-events.md), FIX
semantics in the [FIX contract](../contracts/fix-gateway.md). Establish current
implementation evidence from source, effective deployment configuration,
executable tests and owning Issues; the archived Phase 1 inventory is historical,
not evidence of present Local certification.
