# Local Unified Market Data — source-backed operation and rebuild

Status: #282 isolated Java successor and rendered Local target; **not deployed or certified**.
The earlier #270 Local implementation is retained as historical source context.
ADR-0015 and `docs/plans/local-unified-market-data-spec.md` govern this original
Local implementation. ADR-0018 subsequently accepts the same five-owner Unified
Market Data architecture as the project-wide target. The retained Standard 15/150
Projection/Streamer source is legacy, not an accepted parallel runtime.
This procedure describes the five-owner / 400-book target and its mandatory
source checks, not a completed or authorized Local cutover.

## Source and public contracts

The isolated candidate renders a single `unified-market-data` `Recreate`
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

Source-backed PostgreSQL 18.4 and isolated Kafka 4.4.0 transport tests,
real gRPC subscriber/bootstrap tests, source-negative tests and Local/Standard
manifest render assertions are component/integration evidence only. They are
**not** a deployment of the approved Local generation, full #267 five-owner
stress/resource certification, #268 four-phase public FIX fault acceptance,
or #269 clean-source `verifyAll`. The withdrawn 30,000,000,000-byte aggregate
memory cap is not a PASS/FAIL oracle; retain per-container requests/limits and
real RSS, cgroup peak/OOM, Pod UID, node and scheduling observations when
authorized run-owned fixtures are exercised.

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
