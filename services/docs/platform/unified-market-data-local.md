# Local Unified Market Data — source-backed operation and rebuild

Status: Local implementation for GitHub Issue #270; focused verification scope only.
ADR-0015 and `docs/plans/local-unified-market-data-spec.md` govern this original
Local implementation. ADR-0018 subsequently accepts the same five-owner Unified
Market Data architecture as the project-wide target. The retained Standard 15/150
Projection/Streamer source is legacy, not an accepted parallel runtime.
This procedure applies **only** to the implemented Local five-owner / 400-book topology.
It does not certify completion of the project-wide cutover.

## Source and public contracts

Local renders a single `unified-market-data` Deployment with one `Recreate`
Pod and gRPC `MarketDataService` on port 50053. The deployed image remains
`simplematch/market-data-projection:local`; it is not a new Gradle module.
Before accepting a source record, startup proves that **both**
`matching.commands` and `matching.events` retain all five physical partitions
from offset zero, and that `matching.commands` offset zero of each partition
contains a valid, mutually consistent Open Barrier. An Open Barrier is a
command and does **not** emit a corresponding Matching Event. Consequently,
`matching.events` offset zero alone does not certify a complete initial Book.
The initial proof pins the trading session, market-reference artifact and
routing version; a later identity mismatch fails closed for Market Data.

The Unified Kafka consumer reads raw `byte[]` keys and values, preserves the
exact source event identity/hash, and seeks assigned partitions to the
PostgreSQL **committed expected-next offset**, not their Kafka group offset.
All accepted offsets, including no-visible-change records, advance the
`unified_partition_progress` and `unified_source_inbox` rows in the same
PostgreSQL transaction as the Book, durable latest complete five-level
snapshot and internal generation. Only after the transaction physically
commits may the source consumer ACK. Duplicate physical replay is idempotent;
gap, truncated retention or conflicting same-event payload must not be
silently skipped, dead-lettered as success or ACKed.

Every physical source Event ID and exact raw Kafka payload SHA-256 also
advances a rolling SHA-256 prefix stored atomically with PostgreSQL progress.
Startup scans all five `matching.events` partitions through captured broker
end offsets and reconciles the retained physical prefix with PostgreSQL at
every nonzero committed checkpoint; this includes duplicate and non-visible
events. A dedicated raw consumer repeats the complete history check on every
Kafka partition reassignment **before** source seek, and rejects missing
retention, checkpoints beyond broker end and same-length but different source
history. A full 30-day retained journal has not been load-calibrated against
Kafka rebalance/max.poll.interval latency; that remains an availability
evidence gap rather than permission to weaken the fail-closed source proof.

Each newly committed visible snapshot prompts a best-effort **complete**
five-level protobuf notification, immediately and without a second Kafka
publication. It does not guarantee delivery of every intermediate version.
Every new subscription registers before loading latest PostgreSQL committed
snapshots and suppresses duplicate/stale versions; slow subscribers use bounded
queues and are isolated. An ordinary Pod restart reuses persisted generation,
Book, latest snapshots and exact source progress. Public Instrument Sequence
must **not** be compared across independent subscriptions following a rebuild.
The public gRPC attempt occurs after PostgreSQL commits but before the Kafka
ACK; a failed broker ACK must not omit the attempt for a committed visible
version. Public sink errors are isolated and do not prevent source ACK.
Subscriber configuration is additionally bounded to 262,144 total allocated
queue-reference slots; this is not a measured Local memory-cap certification.

## Verified rebuild and failure response

The Local overlay keeps `rebuild.http-enabled=false` by default. An operator
must deliberately enable the authenticated Unified rebuild interface with a
valid operator token. When both `unified.enabled=true` and
`rebuild.http-enabled=true`, the **legacy** reset controller is excluded.
Only the Unified controller is eligible to run a rebuild.

The Unified procedure is one-shot per Pod: stop the Kafka source writer and
await the actual stop callback; close and terminate all previous gRPC streams;
re-prove Open Barriers and a complete contiguous retained event journal to
captured partition end offsets; verify the initially pinned source history;
then perform a **rollback-only PostgreSQL preflight** that temporarily resets
Unified state and replays every retained business event against the actual
Order Book logic, without committing the temporary reset. Only after that
semantic reconstruction succeeds may a separate transaction atomically rotate
the internal PostgreSQL generation and clear Unified-only reconstructible
state. The response is `RESTART_REQUIRED`.
An operator subsequently recreates the **single Local Pod**, where a new
complete source proof is required before replay. Neither the procedure nor
its response resets any Kafka consumer group offsets, deletes connector slots,
clears critical state, or reopens trading admission.

If writer quiescence fails, gRPC termination is not confirmed, source history
cannot be reconstructed or the database transaction fails, the rebuild is
fail-closed and may not continue serving the old generation from this Pod.
Preserve broker retention, PostgreSQL rows, source identities and evidence;
do not use the historical CDC/Streamer runbook as a recovery shortcut.
Market Data remains an optional consumer and is not part of Gateway admission
eligibility. Critical Risk/Account Kafka Connect stays independent, with two
Local workers, three Kafka brokers and RF3/minISR2.

## Scope of evidence and nonclaims

For every Kafka-related project verification, preserve existing JVM options and
enable Native Memory Tracking in the invoking shell before running Gradle or
Kafka tooling:

```bash
export KAFKA_OPTS="${KAFKA_OPTS:-} -XX:NativeMemoryTracking=summary"
```

A host shell export does **not** automatically propagate into Kubernetes Pods.
The Local-only overlay therefore sets the same `KAFKA_OPTS` JVM flag explicitly
for the three Kafka brokers and the two critical Kafka Connect workers. The
broker's `kafka-server-start.sh` and Connect's Kafka launcher consume that
variable. Staging/Production and Standard 15/150 templates were outside the
original #270 implementation scope. Their ADR-0018 migration is separately gated.
NMT enabled at JVM startup is distinct from proof that an image contains and
permits `jcmd`; cgroup current/peak/limits, process RSS, OOM and workload
identity must still be measured. `PARTIAL_JVM_UNVERIFIED` is not a full resource
certification, and existing strict resource tests remain strict.

Source-backed PostgreSQL Testcontainers and embedded-Kafka transport tests,
real gRPC subscriber/bootstrap tests, source-negative tests and Local/Standard
manifest render assertions are component/integration evidence only. They are
**not** a deployment of the approved Local generation, full #267 five-owner
stress/resource certification, #268 four-phase public FIX fault acceptance,
or #269 clean-source `verifyAll`. The withdrawn 30,000,000,000-byte aggregate
memory cap is not a PASS/FAIL oracle; retain per-container requests/limits and
real RSS, cgroup peak/OOM, Pod UID, node and scheduling observations when
authorized run-owned fixtures are exercised.

## 現況與尚未完成的 accepted ADR 義務

**CURRENT — source boundary:** Local Unified 由
`services/market-data-projection` 模組實作，Deployment 為
`unified-market-data`；Open Barrier Job 完成不代表完整
`matching.events` retained history。五個 physical partition
必須獨立證明初始 session/Open Barrier 與完整 Event prefix，
才可恢復 Book、committed snapshot 和 gRPC stream。

**TARGET — ADR-0018/0019：**最終全域移除 legacy Projection、
Streamer、Redis、`marketdata.events` 與 Standard selector；
將 Unified 與舊 `market_data_projection` schema 拆開到
`unified_market_data`，以服務專屬 fresh Flyway V1、獨立
owner/migrator、非 owner Runtime grants 運作。現行 Local
V6 `unified_*` tables 和 generic T01/T02 tooling 不能證明
此全域 cutover、30 天 retained-source load、五 owner 壓測、
故障恢復或 `verifyAll` 已經 PASS。
不可新增每版 gRPC 必達承諾，也不可讓 Market Data 阻擋 admission。
