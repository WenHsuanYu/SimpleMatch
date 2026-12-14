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

**CURRENT — fresh Schema 與授權原始碼：**`risk_service` 由單一 V1 建立 Outbox、
Admission Journal、CDC Observation、lag 與 Local diagnostics，保留首次觀察
SHA-256、不可變 Trigger 及原有消費語義；不再執行歷史資料回填或 V17
cluster role DDL。原生 PostgreSQL `psql` 建立非 owner 的 Runtime／CDC Login，
官方 Flyway 在獨立 Migrator 身分下執行 V1，並使用
`db/authorization/risk-service/afterMigrate.sql` 授權。Runtime 對 Outbox 僅有 `SELECT, INSERT`，不得
`UPDATE, DELETE, TRUNCATE`，而且正常 Journal／Outbox 交易仍可完成。

**TARGET — #276/#277/#271/#285 驗收整合：**重播與 CDC 觀察仍須證明
PostgreSQL commit-before-Kafka-ACK；Publication 在 Connect 前由獨立授權
階段建立。上述原始碼／disposable PostgreSQL 測試不代表 Local Kubernetes
已部署專屬 DSN、依序通過啟動閘門或完成 `verifyCdc`／`verifyAll`。
ADR-0019 已取代 ADR-0017 的 V17 角色建立程序。

**TARGET — ADR-0018：**完成全專案五分區/每 owner 400 books 的
Matching 路由收斂；不能把 Local `LOCAL_5_400` 等同舊 Standard 清退完成。
權威來源：`services/risk-service/src/main/`、ADR-0016–0019、
`deploy/k8s/overlays/local/postgresql/`、`services/risk-service/src/main/resources/db/`。
