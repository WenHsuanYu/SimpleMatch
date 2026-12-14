# Local Unified Market Data — source-backed operation and rebuild

Status: Local Unified Java implementation and rendered five-owner target;
**deployment and complete-Local certification are blocked**. ADR-0018 and
ADR-0019 govern the five-owner/400-book runtime and PostgreSQL authority
requirements. The separate Projection/Streamer source remains selected by
some dependency regressions but is not the accepted parallel Local runtime.
This procedure describes the applicable source and rebuild contracts, not
an already certified deployment.

## Source and public contracts

The Local manifest renders a single `unified-market-data` `Recreate`
Deployment and gRPC `MarketDataService` on port 50053 from the dedicated
`:services:unified-market-data` Java 25 application and
`simplematch/unified-market-data:local` image definition. The image has
**not** been built or deployed, and the new Pod has not been certified.
It requires independently authenticated `unified_market_data_runtime`
PostgreSQL access, an immutable operator-pinned source generation and mTLS.
See the [owner README](../../unified-market-data/README.md) for exact env
and Secret/ConfigMap names.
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
history. The PostgreSQL cold proof uses a transaction-local 2-second lock
timeout and the caller's proof timeout for statement and transaction execution.
Both limits are verified against a blocked progress-table read. They bound
server-side execution, not database network failure or the entire source proof.
Representative Local retained-history replay has not been load-calibrated against
Kafka rebalance/max.poll.interval latency. Record actual bytes, records and elapsed
time at the existing Local workload gate; a production-sized 30-day replay is not
an extra Local gate. Existing configured retention/capacity and complete-history
proof are unchanged; no source gap may be skipped.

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

## Rebuild and failure response — component command, deployment procedure pending

The dedicated #282 Java application performs fresh generation pinning only
when all five `matching.events` histories are empty, and ordinary restart
against the unchanged PostgreSQL generation and complete retained history.
The `installDist` binary now supports exactly one offline subcommand,
`/app/bin/unified-market-data rebuild`. It uses existing Local source configuration,
the **restricted migrator** DSN and the three independent run-owned PostgreSQL
bootstrap attestation fields (`RUN_ID`, `DATABASE`, `SYSTEM_IDENTIFIER` under
`SIMPLEMATCH_BOOTSTRAP_`), plus a private bounded capture. Those identity fields
must be supplied by the future run-owned deployment controller, not re-read
from the DSN. The command displays the verified disposable database,
PostgreSQL instance ID and old generation before requiring the typed
`rebuild <database> <system-identifier> <old-generation-uuid>` confirmation. It
reports captured records/bytes, proof/replay elapsed and the committed new generation.
The internal `UnifiedGenerationRebuild` module performs an atomic semantic
replacement under the dedicated migrator's physical advisory-lock session.
Actual Kafka/PostgreSQL/mTLS component tests cover the stopped runtime, rebuilt
latest, mixed visible/nonvisible retained history, rollback after late semantic
failure and an injected capture-file cleanup failure. They do **not** establish
old-process exclusion in a real Kubernetes deployment. The former #270 Projection
rebuild controller is historical and must not be invoked against the dedicated
`unified_market_data` schema.

A future deployed rebuild procedure requires operator-controlled writer quiescence,
termination of old gRPC streams, complete source reconstruction proof, an
atomic Unified-only generation transition and a fresh verified startup. If
any precondition fails, preserve PostgreSQL/Kafka evidence and remain stopped.
The Java command is callable but **not safe as a standalone deployed operation**:
confirmation attests prior process termination; the Java process cannot prove it.
Its current fixed disk/transaction budgets are not five-owner capacity-certified.
The deployed procedure must stop the controller, verify actual old-process exit,
hold maintenance admission through replacement, update the generation configuration,
and allow a new verified start only after success. This deployment control flow
is still a target, not implemented or certified by the new Java subcommand.
Never reset Kafka offsets, delete connector slots, reuse the retired
CDC/Streamer rebuild workflow or reopen trading admission.
Market Data remains an optional consumer and is not part of Gateway admission
eligibility. Critical Risk/Account Kafka Connect stays independent, with two
Local workers, three Kafka brokers and RF3/minISR2.

## Scope of evidence and nonclaims

Native Memory Tracking is an optional diagnostic for Kafka-related
verification. Preserve existing JVM options if investigating memory usage:

```bash
export KAFKA_OPTS="${KAFKA_OPTS:-} -XX:NativeMemoryTracking=summary"
```

A host shell export does **not** automatically propagate into Kubernetes Pods.
The Local acceptance boundary requires neither NMT nor `jcmd`, mandatory
cgroup/RSS measurements, nor a separate OOM evidence inventory. Preserve
configured requests/limits, actual workload completion, readiness, business
fault/recovery assertions and run-owned cleanup. Memory diagnostics may help
investigate failures; their absence alone is not an acceptance failure.

Source-backed PostgreSQL 18.4 and isolated Kafka 4.4.0 transport tests,
real gRPC subscriber/bootstrap tests, source-negative tests, a successful
Local manifest render and negative rejection tests for non-Local profiles
are component/integration evidence only. They are
**not** a deployment of the approved Local generation, full #267 five-owner
stress/resource certification, #268 four-phase public FIX fault acceptance,
or #269 clean-source `verifyAll`. The withdrawn 30,000,000,000-byte aggregate
memory cap is not a PASS/FAIL oracle. Retain per-container requests/limits,
actual business Pod/incarnation identities where required, and the selected
workload and recovery oracles when authorized run-owned fixtures are exercised.

## 現況與尚未完成的 accepted ADR 義務

**CURRENT — candidate source boundary:** 專屬
`services/unified-market-data` 模組已具備 PostgreSQL fresh V1、Kafka
retained-source proof 與 mTLS gRPC，但尚未部署 Local；Open Barrier Job 完成不代表完整
`matching.events` retained history。五個 physical partition
必須獨立證明初始 session/Open Barrier 與完整 Event prefix，
才可恢復 Book、committed snapshot 和 gRPC stream。

**TARGET — ADR-0018/0019：**候選 Local manifest 已排除 legacy
Projection、Streamer、Redis 與獨立 Market Data CDC，改用
`unified_market_data` fresh V1、專屬 Flyway Job 與 Runtime Secret
contract。但實際 runtime/migrator 權限佈建、來源身分、
Matching 五分區一致性、operator rebuild、具代表性的 Local retained-source
load、五 owner 壓測、故障恢復與 `verifyAll` 尚未 PASS。完整 30 天 production
replay 與維運 SLA 不列為額外 Local gate；既有 Kafka retention/capacity 契約不變。
不可新增每版 gRPC 必達承諾，也不可讓 Market Data 阻擋 admission。

**OPEN — 部署與驗證缺口：** `RiskCommandDeployment` 在 #285
專屬 PostgreSQL runtime/migrator 身分、mTLS、來源世代與 bootstrap
驗證完成前，會拒絕 Unified Local 部署。Kubernetes 的 image、
fresh `unified_market_data` SQL 與 source oracle 持久化 provenance
checksum 已完成 focused 修正與測試，且支援 fresh V1 零位移 checkpoint。
但所選 Kubernetes 情境仍呼叫明文 gRPC observer；新增的 mTLS observer
尚未接入 #285 必須供應的專屬短效 client 憑證與 server trust。
上述測試仍須重跑完整 `verifyAll`，不能拿 Java 元件層 PASS
替代部署的安全、來源與資源證明。
