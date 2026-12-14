# Persistence service specification

`persistence` owns durable read models, replay support, and audit-oriented projections. It is not an
authority for order admission, matching, or account state.

## Owned responsibilities

- Own the `persistence` schema and its projection lifecycle.
- Persist the immutable trade and both maker/taker fill facts with the durable
  Matching Event inbox and partition progress in the owning PostgreSQL transaction.
- Maintain order and execution read models through the service-owned Matching Event consumer.
- Record processed-event identities so projection consumers can be idempotent.
  Persistence is not the source for reconstructing a Matching order book; Matching
  replays its own retained command journal.

## Boundary and current scope

The current source includes `PersistenceMatchingEventConsumer` and its transactional
projection writer. The Kafka listener starts only when
`simplematch.persistence.matching-events.enabled` is enabled. Source presence
and focused tests do not prove that a particular deployment has enabled the
listener or passed complete Local certification.

Event payloads, delivery semantics, and replay rules are shared concerns. They belong in the
cross-cutting contracts and platform documentation under
`services/docs/`, not in this service-local specification.

## Source of truth

This page is the target specification entry point for persistence-owned projection behavior.
Keep service-specific consumer, projection, and audit decisions here.

## 現況與尚未完成的 accepted ADR 義務

**CURRENT — source boundary:** `PersistenceMatchingEventConsumer` 與
inbox/progress store 實作 service-owned Matching Event 投影及冪等處理。
Kafka record ACK 必須晚於相應資料庫 commit；consumer 啟用仍取決於
effective configuration，並非有類別就視為 deployed PASS。

**CURRENT — fresh V1:** 在新建 run-owned database 中直接建立
`matching_event_inbox`、`trades`、`order_fills`、
`matching_order_projections`、`matching_consumer_progress`、
`matching_consumer_quarantines`。不建立或遷移歷史 orders/executions/inbox。
首次處理的 physical Kafka offset 必須為 0；後續只有相鄰 offset 可推進
checkpoint，已確認同 EventID/相同 payload 的重播不得倒退 checkpoint。
非連續 offset 拒絕並使本次 application transaction rollback。
Offset 0 是 fail-closed 的起始條件，不單獨證明 retained source 或 topic identity。

**CURRENT — isolated authorization and consumer verification:** PostgreSQL migration
使用官方 Flyway 與 `db/authorization/persistence/afterMigrate.sql`，由獨立 migrator 安裝 fresh schema
及精確 Runtime grants。受限 Runtime 整合測試使用真正 PostgreSQL、Kafka broker、
Spring listener 與 application transaction proxy，驗證後段 SQL 失敗時五張
業務／進度表原子 rollback、Kafka offset 不推進、同 group 重播、duplicate
及 identity conflict。交易實際 commit 後、listener ACK 前，以獨立連線檢查
PostgreSQL durable state 與 broker committed-next。
此為隔離元件驗證，不代表 Local Pod 的 credential、pool 或部署啟動已驗收。

**CURRENT — concurrent inbox claim:** 同 EventID 的競爭 INSERT 使用 PostgreSQL
`ON CONFLICT DO NOTHING`，在同一個有效 transaction 內比對既有 payload
fingerprint。不得捕捉唯一鍵違規後，於已 aborted 的 transaction 中繼續查詢；
真實 PostgreSQL 併發測試驗證只保留一份 facts，且兩個 application transactions 均可完成。

**TARGET — ADR-0018/0019：**將獨立 schema owner、非 owner Runtime、
精確 grants 與跨 schema/PUBLIC 權限拒絕落實於 Local deployment；
已退役的 Standard 15-partition selector 不應重新引入；
維持現行五分區來源身份、連續 checkpoint、重播與 fail-closed。
通用 PostgreSQL 工具測試及歷史 consumer PASS 不能取代目前 Local 驗證。
權威來源：`services/persistence/src/main/`、ADR-0018/0019。
