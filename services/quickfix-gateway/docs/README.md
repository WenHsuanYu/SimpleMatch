# QuickFIX gateway specification

`quickfix-gateway` owns the external FIX session boundary. It normalizes FIX messages, records
inbound intent durably, and performs synchronous submission to `risk-service`; it does not own risk
decisions or matching order.

## Owned responsibilities

- Accept and manage FIX 4.4 sessions.
- Map supported inbound FIX order flow to internal commands.
- Append inbound traffic to the local write-ahead log before the first business-level
  acknowledgement.
- Return `PendingNew` after confirmed durable Risk acceptance **or** for a
  non-terminal `UNKNOWN` new-order outcome caused by transport uncertainty.
  The latter must carry a client-safe pending-confirmation message and must
  never be represented as Risk acceptance or business rejection.
- Map final `matching.events` to restart-safe outbound FIX delivery for the owning session.

## Session ownership and interruption behavior

The configured gateway `ownerId` claims each `SessionID` at logon **within
that Gateway process**. `FixSessionOwnership` uses an in-memory map; claims are
idempotent for the same owner, and a conflicting owner within that process fails
closed and cannot process application messages or emit FIX execution responses.
This map is **not** a distributed claim, cross-Pod fencing or standby takeover
mechanism. The deployment's owner-aware endpoint and same-owner restart model are
maintained in the [Gateway runtime contract](../README.md) and Local deployment
configuration. The [historical scale-out study](../../../docs/plans/archive/quickfix-gateway-session-scale-out.md)
does not authorize multiple Local owners or standby promotion.

The admission gate checks `NewOrderSingle` and `OrderCancelRequest` independently.
`NEW_ORDERS_PAUSED` rejects new orders while permitting cancellation requests
to pass the **Gateway ingress gate**, not guaranteeing they reach Risk's
durable journal. Current Risk `admitCancel` also runs CDC backpressure before
its transaction, which may reject cancellations when the lag metric is
excessive, stale or invalid. This is an unresolved end-to-end availability
gap, explicitly distinguished in the
[Gateway operation contract](../../docs/platform/gateway-admission-operations.md);
the intended pause-time cancellation guarantee must not be reported as
verified from this gate alone.
`PRE_OPEN`, `MARKET_INTERRUPTED`, and `CLOSED` reject both. A rejected request
receives the state's stable FIX rejection before WAL append or Risk submission.
The operational `open` command, subject to readiness checks and the terminal `CLOSED` state,
resumes the permitted paths; the gate's source method is `GatewayAdmissionGate.open()`.

## Source of truth

The service's [runtime README](../README.md) is the canonical implementation and operation guide.
This page is the target-specification entry point: it defines the gateway's ownership boundary
without copying the shared event, ordering, or reliability specifications.

Keep FIX-session and ingress-specific decisions with this service. Keep cross-service protocols and
architecture rules in `services/docs/`.

## Anti-corruption layer

FIX is an external protocol model, not the internal order domain. `FixOrderSnapshot` and
`FixExecutionIdentity` form the small adapter vocabulary needed by `FixMessageMapper`. Production
callers create the order snapshot from the durable
`WalRecord`, then supply one execution identity and, for rejection, one reason text. This removes
positional seven- and eight-argument calls while keeping QuickFIX classes and FIX field semantics
inside the gateway.

The gateway must not promote FIX-specific fields such as `ClOrdID`, `ExecID`, or `OrdStatus` into
shared domain types. The mapper remains responsible for the exact wire representation, which is
protected by golden-message tests.

## 現況與尚未完成的 accepted ADR 義務

**CURRENT — source boundary:** Gateway 先強制持久化 normalized FIX WAL
與 UNKNOWN recovery sidecar，再向 Risk 提交；transport uncertainty
不能被改寫成 business rejection。對同一 FIX `SessionID`，不同
owner 不能接管處理；最終 Matching Events 透過 durable FIX delivery
ledger 做重送與冪等回報。same-owner restart 不等於 standby failover。

**CURRENT／TARGET — ADR-0018/0019：**Gateway live collector 已依
`MatchingTopologyProfile` 選擇五或十五個 Matching owner；Local
overlay 已指定 `LOCAL_5_400`，focused tests 亦覆蓋五 owner。
但真實部署的 fail-closed readiness 與必須手動 `open`，仍須
以現行 Local runtime／完整驗收證據確認，不能把 source 測試當作 PASS。
後續須以 fresh `quickfix_gateway` Flyway V1、schema owner 與非 owner
Runtime grants 保存 FIX session、message 與交付狀態，實測拒絕
未授權 DDL/DML。T01/T02 工具驗證與歷史 Gateway 測試都不能當成
已完成五 owner cutover 或 Local `verifyAll`。
權威來源：`services/quickfix-gateway/src/main/`、
`services/quickfix-gateway/README.md`、ADR-0018/0019。
