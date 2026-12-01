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

**TARGET — ADR-0018/0019：**獨立 `persistence` 業務 Flyway V1、
schema owner、非 owner Runtime、精確 grants 與跨 schema/PUBLIC
權限拒絕測試；移除最終 source 的 Standard 15-partition selector，
仍維持五分區來源身份、連續 checkpoint、重播與 fail-closed。
通用 PostgreSQL 工具測試及歷史 consumer PASS 不能取代目前 Local 驗證。
權威來源：`services/persistence/src/main/`、ADR-0018/0019。
