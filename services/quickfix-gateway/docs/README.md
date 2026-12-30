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
configuration. Multiple Local owners and standby promotion are not authorized.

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

## 持久化與驗證契約

Gateway 先強制持久化 normalized FIX WAL
與 PostgreSQL `fix_command_intents`（狀態 `UNKNOWN`/`PENDING`/`ACCEPTED`/`REJECTED`），再向 Risk 提交；transport uncertainty
不能被改寫成 business rejection。對同一 FIX `SessionID`，不同
owner 不能接管處理；最終 Matching Events 透過 durable FIX delivery
ledger 做重送與冪等回報。same-owner restart 不等於 standby failover。

Gateway live collector 使用選定 topology 的完整 Matching owner 集合（Local 五個，Staging/Production 十五個）；
部署驗證須證明 fail-closed readiness 與手動 `open`。
Fresh `quickfix_gateway` schema 由獨立 migrator 安裝；整合驗證非 owner Runtime
的 JDBC Store/Log、交付 ledger、交易回滾及 commit-before-ACK。
Live ingestion 綁定選定 topology 的完整 Kafka topic instance，以 verified
read-committed cursor 證明可見位置及 durable predecessor；不允許 raw
history 接管已綁定的 checkpoint。
QuickFIX/J 中斷於 message 持久化與 sender sequence 更新之間時，
重試需要 `messages.UPDATE`；其他 inbox、audit 與 log 權限維持原政策。
部署驗收須驗證 restricted principal wiring 與 live FIX session restart。
權威來源：`services/quickfix-gateway/src/main/`、
`services/quickfix-gateway/README.md`、ADR-0018/0019/0022。
