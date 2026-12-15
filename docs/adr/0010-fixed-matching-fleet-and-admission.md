# Fence a fixed Matching fleet and centralize admission in one Gateway

Status: accepted.

ADR-0018 defines five fixed Matching owners, each allowed up to 400 books. Environment-specific scheduling and security require separate verification.

The owner-approved [Runtime specification #341](https://github.com/WenHsuanYu/SimpleMatch/issues/341)
separates Gateway durable receipt from trading submission permission during
an explicitly authorized bounded PostgreSQL interruption, without changing
the single operational authority, manual OPEN or fail-closed integrity
contract. The JDBC-backed FIX session store below is the current
implementation; native FileStore replacement is a qualification candidate,
not a second store or a verified failover mechanism.

## Context

Manual Kafka partition assignment keeps instrument ownership stable and avoids consumer-group
rebalance. It does not by itself prevent two processes from consuming the same partition. The
trading system also needs one place to combine operational facts for admission decisions:

- Market Reference identity.
- Matching recovery.
- Critical-consumer lag.
- Quarantine.
- Session time.

## Decision

Local runs one QuickFIX Gateway and five native Matching pods. `matching-N` maps directly to
partition `N`. StatefulSet identity, a dedicated `ReadWriteOncePod` PVC, and a renewable Kubernetes
Lease protect each Matching ordinal. A pod requires a valid infrastructure-owned
`PartitionOwnershipPermit` before it can poll, replay, match, publish, or become Ready. The process
fences itself after five seconds of Lease uncertainty. The normal recovery runbook prohibits force
deletion.

The Gateway starts in `PRE_OPEN` and owns the admission state machine:

- `PRE_OPEN`: the Gateway rejects new orders and cancels.
- `OPEN`: the Gateway accepts new orders and cancels.
- `NEW_ORDERS_PAUSED`: the Gateway rejects new orders and accepts cancels.
- `MARKET_INTERRUPTED`: the Gateway rejects new orders and cancels.
- `CLOSED`: the Gateway remains closed for the rest of the trading day.

Operators use `status`, `open`, `pause-new-orders`, `interrupt-market`, and `close-day`. Only `open`
can open admission. It always repeats the complete readiness validation. Session close
automatically closes admission. Failure recovery never automatically reopens admission.

Infrastructure adapters collect Risk status, Matching pod/Lease/recovery status, Kafka end offsets,
and Persistence/Account/QuickFIX critical-consumer status. Gateway domain logic sees only status
values for those services, combined as `TradingSystemStatus`. It does not depend directly on
Kubernetes or Kafka client types.

Admission uses fresh, consistent observations and fails closed on expired or unsafe evidence. See the [current admission policy](../../services/docs/platform/gateway-admission-operations.md). Zero market activity is compatible with Ready status; identity conflicts require operator investigation.

Market-data projection is non-critical and does not participate in admission readiness.
Persistence, Account, and QuickFIX use independent critical consumer groups and durable inboxes.
Persistence stores immutable trades and two order-fill legs. Account atomically applies fill and
reservation transitions.

QuickFIX durably stores event receipt and delivery intent for each order. It uses stable FIX
execution identity and a JDBC-backed session message store. Unified Market Data is non-critical and fails closed independently on incomplete source or identity conflicts.

## Consequences

The Gateway becomes the single Phase 1 authority for operational admission. It does not become a
separate coordination service. Healthy Matching partitions continue existing work during a global
pause of new orders. **The intended contract** keeps cancellations accepted
and durably waiting for a recovering partition. **Current Local implementation
does not fully prove this guarantee**: Risk's CDC lag backpressure also runs
before cancel journaling and can reject a cancellation which the Gateway
allows through `NEW_ORDERS_PAUSED`. See the
[current Gateway/Risk source gap](../../services/docs/platform/gateway-admission-operations.md).
The system neither reassigns partitions nor adds order books intraday.

External CPU pinning, scheduling and recovery certification are separate from Local acceptance.

## Considered options

- This decision defers multiple QuickFIX owners because shared session ownership, fencing, and
  failover are incomplete.
- This decision rejects consumer-group rebalance. A failed partition must not move to another
  Matching process.
- This decision rejects a standalone Operational Coordination service. The single Gateway can
  combine the required operational facts through adapters.
- This decision rejects Kubernetes readiness as the only admission check. Kubernetes readiness does
  not express artifact identity, Kafka progress, quarantine, or deterministic recovery.
