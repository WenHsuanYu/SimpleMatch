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

The service exposes two gRPC services defined in
[`account.proto`](../../../proto/simplematch/v1/account.proto):

- `AccountReservationService.Reserve` — hot-path reservation authority. Callers supply a stable
  `command_id` in the public reservation request. The transport adapter maps that identity to
  the internal `RequestId` used for idempotency. A repeated command must not create a second
  reservation or apply a fill twice.
- `AccountProvisioningService.ProvisionLimit` and `AccountProvisioningService.ProvisionPosition` —
  controlled administrative provisioning for daily buy notional limits and long inventory,
  enforcing domain invariants and emitting durable `AccountCapacity` outbox events. (`getLimits`
  and `getPositions` remain internal Java methods on `ReservationService`, not gRPC RPCs.)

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

Each request, reservation, order, account, quantity, and price role has a distinct Java
type. Transport parsing remains in `GrpcReservationService`;
`ReservationService` owns reservation admission; the verified final Matching
Event application service owns the fill and release transaction. Context-free invariants are checked while the command is created,
while state-dependent invariants are checked after locking account-owned state, including identity
equality and `fill quantity <= remaining quantity`.

## Durable Account authority

Account IDs are canonical UUIDs at the gRPC, domain and PostgreSQL
`account_id` boundaries; upstream services and Gateway preserve them
without deriving alternate identities. A future human-readable external
account identifier requires an explicit Account-owned lookup contract.
`ReservationService` owns reserve, query and controlled provisioning.
Fill and release are package-internal participants in the verified Matching Event transaction.
`AccountAuthorityReader` acquires the account-owned locks and
`AccountAuthorityLifecycleWriter` persists reservation request claims and optimistic versions;
repository adapters do not independently decide reservation outcomes.

The upstream business `trading_day` is required for reservation and is
retained for release/fill; wall-clock fallback and Account admission v1
are retired. The current-day `getLimits` request is a distinct read.
Risk reuses the original `command_id` as the Account reservation
request identity on retry, not a new idempotency key.
`account_service.matching_event_inbox` alone deduplicates verified Matching Events.
Its claim, both legs, authoritative limits and positions, reservation and capacity outbox
events and verified progress commit together. Replays never repeat business effects;
conflicting raw payload fingerprints fail closed. Per-leg execution IDs and the inner inbox
are not part of the active contract.
Concurrency, rollback and lock ordering remain independently
testable PostgreSQL behavior; a component PASS is not deployed evidence.

## 持久化與驗證契約

Account 負責 Reservation、limit、position、
fill 的本地交易；Matching Event consumer/inbox 負責 idempotent 更新、
durable checkpoint，資料庫提交先於來源 Kafka ACK。
Assignment 驗證實際 Kafka topic instance 與部署選定的完整拓撲：
Local 5、Staging/Production 15 partitions。首次 pin 涵蓋全部選定分區，
普通 recovery 不接受不同 topic instance、部分 pin 或跨拓撲變更。
Spring Boot 管理唯一 Runtime JDBC DataSource 與交易管理器，
以 `spring.datasource.url/username/password` 連線至受限帳號及 `account_service` schema。

獨立 Migrator 透過 versioned Flyway migrations 管理 `account_service` schema。
V1 建立 UUID、交易日、Limits、Positions、Reservations、Outbox、
Execution Inbox、Matching Event Inbox、Progress 及 Quarantine 約束。
V2 退役三個未使用的 surrogate ID，採用 Limits 的 (AccountID, TradingDay)、
Positions 的 (AccountID, Symbol) 及 Reservations 的 OrderID 主鍵；
保留 ReservationID、RequestID 唯一性與原有業務資料，不修改 V1。
遷移須在核准的 quiesced 邊界執行，非預期依賴會使 DDL 失敗。
V3 於同一交易鎖定並退役空的舊 Execution Inbox。若有任何舊紀錄，
遷移失敗並保留資料；owner 必須先停止舊 writer/consumer，使用 retained verified
Matching Event 與確切來源證據證明所有舊紀錄已被外層 inbox 涵蓋，
再另行核准處置。不可由筆數、aggregate ID 或 checkpoint 推定覆蓋，
不可自動刪除、重設外層 inbox 或來源進度。
V4 將 Matching Event Progress 與 Quarantine 的物理分區 CHECK 擴至 0–14，
保留既有資料與 grants；Runtime 仍以部署選定拓撲限制來源分區。
該服務的 Flyway migrations 定義非 owner Runtime 所需的 table-level
權限，Outbox 僅有 `SELECT, INSERT`；不得 UPDATE/DELETE/TRUNCATE。
disposable PostgreSQL 18.4 測試驗證正式應用服務 Reservation、冪等重送、
持久化 Outbox、權限拒絕、交易回滾與 Matching Event Inbox／Checkpoint。
Critical CDC fixture 以相同 owner migrations 和 Grants 後才建立命名 Publication，
並以受限 Debezium Login 驗證 Kafka 捕捉及重播。

Local 部署須驗證 bootstrap／Flyway／Secrets／Connect 啟動順序與失敗拒絕。
權威來源：`services/account-service/src/main/`、ADR-0018/0019/0022、
`proto/simplematch/v1/account.proto`。
