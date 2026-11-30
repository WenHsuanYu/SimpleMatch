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

**TARGET — ADR-0018/0019：**從空白 database 建立服務專屬
`account_service` Flyway V1；owner-scoped migration、非 owner
Runtime grant 與 PostgreSQL 實際權限 negative test 不得省略。
Critical Outbox 仍與業務交易原子提交，Account CDC 的命名 publication
及獨立 replication 身分須先於 Connect 建立。
將舊 15-partition profile 清出最終 source/configuration，
保留五分區 EventID、offset continuity、重播及帳務一致性。
通用 T01/T02 成果不構成此服務 V1/CDC/部署的 PASS。
權威來源：`services/account-service/src/main/`、ADR-0018/0019、
`proto/account_v2.proto`。
