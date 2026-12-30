# Trade Ledger service specification

`trade-ledger` owns durable read models, replay support, and audit-oriented projections. It is not an
authority for order admission, matching, or account state.

## Owned responsibilities

- Own the `persistence` schema and its projection lifecycle.
- Persist the immutable trade and both maker/taker fill facts with the durable
  Matching Event inbox and partition progress in the owning PostgreSQL transaction.
- Maintain order and execution read models through the service-owned Matching Event consumer.
- Record processed-event identities so projection consumers can be idempotent.
  Trade Ledger is not the source for reconstructing a Matching order book; Matching
  replays its own retained command journal.

## Boundary and current scope

The current source includes `KafkaMatchingEventConsumer` and its transactional
projection writer. The Kafka listener starts only when
`simplematch.trade-ledger.matching-events.enabled` is enabled. Source presence
and focused tests do not prove that a particular deployment has enabled the
listener or passed complete Local certification.

Event payloads, delivery semantics, and replay rules are shared concerns. They belong in the
cross-cutting contracts and platform documentation under
`services/docs/`, not in this service-local specification.

## Source of truth

This page is the target specification entry point for trade-ledger-owned projection behavior.
Keep service-specific consumer, projection, and audit decisions here.

## 持久化與驗證契約

`KafkaMatchingEventConsumer` 與
inbox/progress store 實作 service-owned Matching Event 投影及冪等處理。
Kafka record ACK 必須晚於相應資料庫 commit；consumer 啟用仍取決於
effective configuration，並非有類別就視為 deployed PASS。

在新建 run-owned database 中直接建立
`matching_event_inbox`、`trades`、`order_fills`、
`matching_order_projections`、`matching_consumer_progress`、
`matching_consumer_quarantines`。不建立或遷移歷史 orders/executions/inbox。
Assignment 時驗證部署選定的 Kafka topology（Local 5、Staging/Production 15 partitions）、
topic instance 與 retained source，要求 retained prefix
仍由 offset 0 開始，並以已 pin 的 PostgreSQL checkpoint seek。
首次 pin 涵蓋全部選定分區；普通 recovery 不接受部分 pin 或跨拓撲變更。
唯一寫入路徑使用 `KafkaMatchingReadCursor.ReadPosition`；`read_committed` 的可見
record offset 可跨越 aborted records 與 transaction markers。交易以 verified predecessor
比較並推進 checkpoint，而非要求 physical offset 相鄰。相同 EventID/payload 的
exact retry 可重複成功，但過期或衝突的 checkpoint 拒絕並 rollback。
既有未 pin 的歷史 fail-closed，不猜測 topic identity 或重設進度。

PostgreSQL migration
使用官方 Flyway，由獨立 migrator 安裝 versioned migrations 與精確 Runtime grants。
V2 將 trade facts、Progress、Quarantine 的物理分區 CHECK 擴至 0–14，
保留既有資料與 grants；Runtime 仍以部署選定拓撲限制來源分區。
受限 Runtime 整合測試使用真正 PostgreSQL、Kafka broker、
Spring listener 與 application transaction proxy，驗證後段 SQL 失敗時五張
業務／進度表原子 rollback、Kafka offset 不推進、同 group 重播、duplicate
及 identity conflict。交易實際 commit 後、listener ACK 前，以獨立連線檢查
PostgreSQL durable state 與 broker committed-next。
同步 ACK 不確定時，已提交的 PostgreSQL facts 保留，read authority 失效並重新驗證；
不將 ACK 失敗誤記為業務 quarantine。錯誤 key 的分區須持久化 quarantine，
同分區後續 record 不可超越，其他健康分區繼續處理。
此為隔離元件驗證，不代表 Local Pod 的 credential、pool 或部署啟動已驗收。

同 EventID 的競爭 INSERT 使用 PostgreSQL
`ON CONFLICT DO NOTHING`，在同一個有效 transaction 內比對既有 payload
fingerprint。不得捕捉唯一鍵違規後，於已 aborted 的 transaction 中繼續查詢；
真實 PostgreSQL 併發測試驗證只保留一份 facts，且兩個 application transactions 均可完成。

Local deployment 須落實 ADR-0018/0019 的獨立 schema owner、非 owner Runtime、
精確 grants 與跨 schema/PUBLIC 權限拒絕，維持五分區來源身份、verified checkpoint、重播與 fail-closed。
權威來源：`services/trade-ledger/src/main/`、ADR-0018/0019/0022。
