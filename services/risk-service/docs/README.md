# Risk service specification

`risk-service` is the authoritative owner of risk validation and durable order admission. A
successful admission response means that the service has persisted its decision; it does not mean
that matching has completed.

## Owned responsibilities

- Validate submit and cancel commands and return a stable acceptance or rejection decision.
- Persist accepted and rejected admissions in the `risk_service` schema.
- Write the corresponding outbox record in the same business transaction as a durable accepted
  decision.
- Preserve idempotent command handling through the command's stable business identity.

## Boundary

The service exposes the synchronous RPCs in
[`risk_v2.proto`](../../../proto/risk_v2.proto). It is the first durable business boundary behind
`quickfix-gateway`.

After durable admission, the outbox supplies the integration boundary for ordered downstream work.
Event schemas, Kafka routing, and consumer guarantees are cross-cutting concerns and therefore
belong in `services/docs/`, rather than being duplicated here.

## Source of truth

This page is the target specification entry point for risk-owned behavior. Keep admission,
validation, and risk-owned persistence decisions here; keep shared architecture and contracts in
their cross-cutting canonical documents.

## Domain model

Risk Admission uses one `Admission` aggregate root per command identity. The root owns the
normalized decision facts, the FIX business-key idempotency identity, and the `PENDING` to
`ACCEPTED` or `REJECTED` lifecycle. Account reservations and matching orders are referenced through
their owning contexts rather than embedded in this root.

`AdmissionCommand` is composed from typed identity, order facts, FIX identity, and an optional
routing reference:

- `AdmissionIdentity` identifies the command, order, account, and trading day.
- `AdmissionOrder` owns the typed symbol, venue, side, quantity, price, order type, and time in force.
- `AdmissionFixIdentity` carries the FIX-facing sender, target, and client-order identities.
- `AdmissionFailure` represents a transport-independent reason that v2 admission cannot continue.

`Admission` owns the state transition after normalization. JDBC and gRPC adapters translate the
aggregate to storage and protobuf fields; they do not define the business meaning. A business
rejection remains a durable domain outcome rather than an infrastructure exception.

## CURRENT — durable admission and reconciliation

Gateway submits through `OrderAdmissionService` v2. Risk validates the
canonical Account UUID and explicit business session, persists the
`admission_journal` `PENDING` state **before** an Account RPC, and
performs the RPC outside its local database transaction. A pending row
means durable Risk ownership, not permission for Gateway to submit a
new command. Risk passes the same `command_id` to Account as the
reservation request identity.

`AdmissionLifecycleTransactions` commits the terminal
`ACCEPTED` or `REJECTED` journal state before returning the terminal result.
For `ACCEPTED`, it also inserts the complete binary Matching-command outbox
record **in the same local transaction**. For `REJECTED`, it commits the
durable rejection without publishing a Matching command.
`PendingAdmissionRecovery`
owns bounded stale-PENDING retries; Gateway does not race that recovery.
`GetAdmissionOutcome(command_id)` returns `NOT_FOUND`, `PENDING`,
`ACCEPTED`, or `REJECTED`. Missing transport replies stay
`UNKNOWN` until durable reconciliation; only a proven
`UNKNOWN + NOT_FOUND` condition permits safe resubmission of the
original identity. `CdcLagBackpressurePolicy` can stop admission
when its authoritative lag bound is exceeded; this is not a substitute
for proving exact CDC first observation under ADR-0016. **Current source
also applies this check to `admitCancel` before its journal transaction.**
With Local backpressure enabled, stale/invalid or excessive CDC metrics
can therefore block cancellation that Gateway's
`NEW_ORDERS_PAUSED` gate would otherwise permit. This is an open
end-to-end availability discrepancy, **not** a certified cancellation
exception; see the
[Gateway state/dispatch distinction](../../docs/platform/gateway-admission-operations.md).

## 現況與尚未完成的 accepted ADR 義務

**CURRENT — source boundary:** `OrderAdmissionApplicationService` 負責 admission、
Account RPC（不跨服務持有資料庫交易）與恢復；`AdmissionLifecycleTransactions`
將 PENDING journal 與終結 journal/outbox 的兩個本地交易分開。Risk CDC 首次觀察
的 fingerprint 及實際 Kafka EventID、topic、partition 驗證不能由一次 consumer
offset 提交取代。程式存在不等於目前部署或 `verifyCdc` 已 PASS。

**TARGET — ADR-0017/0019 尚待 source-bound 驗收：**建立 fresh `risk_service`
業務 Flyway V1、獨立 schema owner/migrator、非 owner Runtime 與獨立 CDC login；
在 CDC 初次觀察前，Runtime 對 Outbox 只能 `SELECT, INSERT`，
不得 `UPDATE, DELETE, TRUNCATE`；後續保留不可變首次觀察證據及
PostgreSQL commit-before-Kafka-ACK。Publication 必須在 Connect 之前
由授權角色建立。ADR-0019 已取代 ADR-0017 以 V17 建立 cluster role 的程序。
`#274/#275` 的通用 Bootstrap/Flyway 工具完成不代表 Risk 業務 schema、
publication、啟動串接及完整 Local 驗收完成。

**TARGET — ADR-0018：**完成全專案五分區/每 owner 400 books 的
Matching 路由收斂；不能把 Local `LOCAL_5_400` 等同舊 Standard 清退完成。
權威來源：`services/risk-service/src/main/`、ADR-0016–0019、
`tools/postgresql-bootstrap/`、`tools/postgresql-migration/`。
