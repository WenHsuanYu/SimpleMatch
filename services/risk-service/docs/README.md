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

`OrderAdmissionService` and `TradingSessionOperationsService.CloseTradingSession` in
[`risk.proto`](../../../proto/simplematch/v1/risk.proto). It is the first durable business boundary behind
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

## Durable admission and reconciliation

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

## 持久化與驗證契約

`OrderAdmissionApplicationService` 負責 admission、
Account RPC（不跨服務持有資料庫交易）與恢復；`AdmissionLifecycleTransactions`
將 PENDING journal 與終結 journal/outbox 的兩個本地交易分開。Risk CDC 首次觀察
的 fingerprint 及實際 Kafka EventID、topic、partition 驗證不能由一次 consumer
offset 提交取代。
Spring Boot 管理唯一 Runtime JDBC DataSource 與交易管理器，
以 `spring.datasource.url/username/password` 連線至受限帳號及 `risk_service` schema；
交易預設逾時維持 8 秒。

`risk_service` 由 versioned Flyway migrations 管理。V1 建立 Outbox、
Admission Journal、CDC Observation、lag 與 Local diagnostics；V2 改用既有
CommandID 作為 Admission Journal 主鍵，退役未使用的 surrogate ID，保留業務資料、
FIX business key 與 Outbox identity。遷移在核准的 quiesced 邊界執行。
保留首次觀察
SHA-256、不可變 Trigger 及原有消費語義。原生 PostgreSQL `psql` 建立非 owner 的 Runtime／CDC Login，
官方 Flyway 在獨立 Migrator 身分下執行 owner migrations，並使用
該服務的 Flyway migrations 授權。Runtime 對 Outbox 僅有 `SELECT, INSERT`，不得
`UPDATE, DELETE, TRUNCATE`，而且正常 Journal／Outbox 交易仍可完成。

重播與 CDC 觀察須證明
PostgreSQL commit-before-Kafka-ACK；Publication 在 Connect 前由獨立授權
階段建立。Local Kubernetes 須驗證專屬 JDBC 憑證及啟動閘門。
Matching 路由使用 ADR-0022 的環境 topology 與核准 Artifact；Book count 由 Artifact 決定。
權威來源：`services/risk-service/src/main/`、ADR-0016–0019、
`deploy/k8s/overlays/local/postgresql/`、`services/risk-service/src/main/resources/db/`。
