# Fence a fixed Matching fleet and centralize admission in one Gateway

Status: accepted.

[ADR-0023](0023-native-matching-lifecycle-and-kafka-recovery.md) supersedes the
Lease/PVC ownership protocol and incarnation-only admission interruption.
R01/R02 and #425 are accepted; R03 and complete Local deployment acceptance
remain pending. Manual OPEN after an actual pause/interruption or Gateway
restart remains required.

ADR-0022 defines five Local and fifteen Staging/Production Matching owners, with Book counts derived from the approved Artifact. Environment-specific scheduling and security require separate verification.

The owner-approved 2026-12-16 amendment to
[Runtime specification #341](https://github.com/WenHsuanYu/SimpleMatch/issues/341)
selects PostgreSQL-only Gateway persistence: native JdbcStore/JdbcLog and
durable intent in the Gateway-owned PostgreSQL schema. It retires #355
receipt-only operation and the FileStore replacement candidate. PostgreSQL
unavailability fails closed; the single operational authority, fresh readiness,
manual OPEN, stable identity and authoritative reconciliation remain required.
The Gateway uses its PostgreSQL intent schema; no durable recovery state may
be reset to recover an existing session.

Recovery uses native infrastructure recovery and manual admission (B0).
Recover the existing trading session and durable business facts. After an actual
pause/interruption or Gateway restart, require fresh readiness, authoritative Risk
reconciliation and an explicit operator OPEN. Healthy Matching incarnation
replacement alone does not revoke OPEN. Reconciliation while closed may establish
existing effects but cannot submit a command that could create a new effect.
After OPEN, any necessary
resubmission must retain the original command identity and trading day.
Admission authorization is process-local and is never restored automatically
after restart. Do not add persistent OPEN authorization, offline receipt,
a recovery scheduler or a second admission authority. No unattended trading
resumption, zero-downtime or fixed recovery-time guarantee is required.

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
partition `N`. The ADR-0023 target trusts normal StatefulSet/Kubelet process replacement
and stable per-partition Kafka transactional IDs. Matching requires no Lease,
ownership RBAC or Kubernetes API token. Before live processing, initialize the producer,
verify pinned identities and stable committed-next C, replay [0,C) without historical
republication and seek to C. Local terminal controls remain irreversible; ordinary
SIGTERM does not require a pending-command drain. Never force takeover while
predecessor termination is unknown.

The Gateway starts in `PRE_OPEN` and owns the admission state machine:

- `PRE_OPEN`: the Gateway rejects new orders and cancels.
- `OPEN`: the Gateway accepts new orders and cancels.
- `NEW_ORDERS_PAUSED`: the Gateway rejects new orders and accepts cancels.
- `MARKET_INTERRUPTED`: the Gateway rejects new orders and cancels.
- `CLOSED`: the Gateway remains closed for the rest of the trading day.

Operators use `status`, `open`, `pause-new-orders`, `interrupt-market`, and `close-day`. Only `open`
can open admission. It always repeats the complete readiness validation. Session close
automatically closes admission. Failure recovery never automatically reopens admission.

Infrastructure adapters collect Risk status, Matching pod/recovery status, Kafka end offsets,
and Trade Ledger/Account/QuickFIX critical-consumer status. Gateway domain logic sees only status
values for those services, combined as `TradingSystemStatus`. It does not depend directly on
Kubernetes or Kafka client types.

Admission uses fresh, consistent observations and fails closed on expired or unsafe evidence.
Incarnation identity supports observation consistency and diagnostics, not an independent
admission lock. See the [current admission policy](../../services/docs/platform/gateway-admission-operations.md).
Zero market activity is compatible with Ready status; source or session identity conflicts require operator investigation.

Market-data projection is non-critical and does not participate in admission readiness.
Trade Ledger, Account, and QuickFIX use independent critical consumer groups and durable inboxes.
Trade Ledger stores immutable trades and two order-fill legs. Account atomically applies fill and
reservation transitions.

QuickFIX durably stores event receipt and delivery intent for each order. It uses stable FIX
execution identity and a JDBC-backed session message store. Market Data is non-critical and fails closed independently on incomplete source or identity conflicts.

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
