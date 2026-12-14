# Account service specification

`account-service` is the authoritative owner of account limits, positions, and order reservations.
It is a synchronous internal service; it does not own order admission, matching order, or execution
delivery.

## Owned responsibilities

- Expose limits and position snapshots for an account.
- Create, release, and apply fills to account reservations idempotently.
- Persist the authoritative account, position, and reservation state in the
  `account_service` schema.

## Boundary

The service exposes the account reservation RPCs defined in
[`account_v2.proto`](../../../proto/account_v2.proto). Callers supply a stable
`command_id` in the public reservation request. The transport adapter maps that identity to
the internal `RequestId` used for idempotency. A repeated command must not create a second
reservation or apply a fill twice.

`risk-service` may use this service to evaluate or reserve account capacity. The service does not
decide whether an order is admitted to matching and does not publish the system-wide event contract;
those responsibilities stay with their owning services and the cross-cutting documentation.

## Source of truth

This page is the target specification entry point for account-owned behavior. Keep account-specific
decisions here. Keep shared transport, event, and platform rules in `services/docs/` so they remain
canonical across services.

## Domain language and lifecycle commands

The account domain exposes three use-case commands rather than transport-shaped parameter lists:

- `ReserveOperation` combines `ReservationRequestIdentity`, `ReservationTerms`, and the explicit
  business trading day for v2 calls.
- `ReleaseReservationOperation` combines the locked `ReservationIdentity` with a release reason.
- `ApplyFillOperation` combines `ReservationIdentity` with one `ExecutionFill`.

Each request, reservation, order, account, execution, quantity, and price role has a distinct Java
type. Transport parsing remains in `AccountReservationV2GrpcService`;
`AccountReservationApplicationService`
remains the transaction owner. Context-free invariants are checked while the command is created,
while state-dependent invariants are checked after locking account-owned state, including identity
equality and `fill quantity <= remaining quantity`.

## CURRENT — durable Account authority

Account IDs are canonical UUIDs at the gRPC, domain and PostgreSQL
`account_id` boundaries; upstream services and Gateway preserve them
without deriving alternate identities. A future human-readable external
account identifier requires an explicit Account-owned lookup contract.
`AccountReservationApplicationService` owns reserve, release, fill,
query and controlled provisioning. `AccountAuthorityReader` acquires
the account-owned locks and `AccountAuthorityLifecycleWriter` persists
the idempotency claims and optimistic versions; repository adapters do
not independently decide reservation outcomes.

The upstream business `trading_day` is required for reservation and is
retained for release/fill; wall-clock fallback and Account admission v1
are retired. The current-day `getLimits` request is a distinct read.
Risk reuses the original `command_id` as the Account reservation
request identity on retry, not a new idempotency key.
`account_service.inbox` deduplicates execution delivery, while each
reservation decision or lifecycle mutation atomically persists its
binary Account Outbox event with the authoritative SQL state.
Concurrency, rollback and lock ordering remain independently
testable PostgreSQL behavior; a component PASS is not deployed evidence.

## 現況與尚未完成的 accepted ADR 義務

**CURRENT — source boundary:** Account 負責 Reservation、limit、position、
fill 的本地交易；Matching Event consumer/inbox 負責 idempotent 更新、
durable checkpoint，資料庫提交先於來源 Kafka ACK。
程式與測試存在不代表目前部署、故障恢復或完整 Local 認證通過。

**CURRENT — T05 fresh Schema 原始碼：**單一正式
`db/migration/account-service/V1__create_account_service_tables.sql`
由 #274 建立的空白 `account_service` schema 與獨立 Migrator 安裝，
直接建立最終 UUID、交易日、Limits、Positions、Reservations、Outbox、
Execution Inbox、Matching Event Inbox、Progress 及 Quarantine 約束；
沒有歷史資料回填或 cluster-role DDL。
`db/authorization/account-service/afterMigrate.sql` 定義非 owner Runtime 所需的 table-level
權限，Outbox 僅有 `SELECT, INSERT`；不得 UPDATE/DELETE/TRUNCATE。
disposable PostgreSQL 18.4 測試驗證正式應用服務 Reservation、冪等重送、
持久化 Outbox、權限拒絕、交易回滾與 Matching Event Inbox／Checkpoint。
Critical CDC fixture 以同一 V1 和 Grants 後才建立命名 Publication，
並以受限 Debezium Login 驗證 Kafka 捕捉及重播。

**TARGET — 尚未驗收：**#278 正式 Standards／Spec 雙軸審查、
完整來源鎖定檢查，以及 #285 的 Local bootstrap／Flyway／Secrets／Connect
實際啟動順序與失敗拒絕。舊 15 分區 profile 的全專案退出仍由
#283/#284 擁有；現階段不能以 source/test PASS 當作完整 Local Gate。
權威來源：`services/account-service/src/main/`、ADR-0018/0019、
`proto/account_v2.proto`。
