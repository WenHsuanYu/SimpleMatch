# QuickFIX gateway specification

`quickfix-gateway` owns the external FIX session boundary. It normalizes FIX messages, records
inbound intent durably, and performs synchronous submission to `risk-service`; it does not own risk
decisions or matching order.

## Owned responsibilities

- Accept and manage FIX 4.4 sessions.
- Map supported inbound FIX order flow to internal commands.
- Append inbound traffic to the local write-ahead log before the first business-level
  acknowledgement.
- Return `PendingNew` only after `risk-service` has accepted durable admission.
- Map final `matching.events` to restart-safe outbound FIX delivery for the owning session.

## Session ownership and interruption behavior

The configured gateway `ownerId` claims each `SessionID` at logon. Claims are idempotent for the
same owner; a conflicting owner fails closed and cannot process application messages or emit FIX
execution responses. The deployment's owner-aware endpoint and same-owner restart model are
specified in [`docs/plans/quickfix-gateway-session-scale-out.md`](../../../docs/plans/quickfix-gateway-session-scale-out.md).

The admission gate checks `NewOrderSingle` and `OrderCancelRequest` independently.
`NEW_ORDERS_PAUSED` rejects new orders while permitting cancellation requests to reach the
durable path. `PRE_OPEN`, `MARKET_INTERRUPTED`, and `CLOSED` reject both. A rejected request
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

**TARGET — ADR-0018/0019：**將原 15-owner operational collector 及部署
配置完整收斂到五 owner，維持 fail-closed readiness 與必須手動 `open`；
以 fresh `quickfix_gateway` Flyway V1、schema owner 與非 owner
Runtime grants 保存 FIX session、message 與交付狀態，實測拒絕
未授權 DDL/DML。T01/T02 工具驗證與歷史 Gateway 測試都不能當成
已完成五 owner cutover 或 Local `verifyAll`。
權威來源：`services/quickfix-gateway/src/main/`、
`services/quickfix-gateway/README.md`、ADR-0018/0019。
