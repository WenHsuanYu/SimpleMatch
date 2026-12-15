# Local Unified Market Data — source-backed operation and recovery

This runbook describes the current Local five-owner source and ordinary
recovery contract under ADR-0018/0019. Execution and acceptance are
controlled by owning Issues and the applicable Local runbook.

## Source and public contracts

The Local manifest renders a single `unified-market-data` `Recreate`
Deployment and gRPC `MarketDataService` on port 50053 from the dedicated
`:services:unified-market-data` Java 25 application and
`simplematch/unified-market-data:local` image definition. It requires independently authenticated `unified_market_data_runtime`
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
commits may the source consumer ACK. Duplicate replay is idempotent; missing visible history, truncated retention or conflicting payload fails closed.

Each committed visible source EventID and exact raw payload SHA-256 advances
the durable rolling prefix. Startup and reassignment reconcile captured
read_committed Kafka history and retained topic identity against PostgreSQL
checkpoints. Aborted records and transaction markers are not business gaps.
The PostgreSQL cold proof uses a transaction-local 2-second lock
timeout and the caller's proof timeout for statement and transaction execution.
Both limits are verified against a blocked progress-table read. They bound
server-side execution, not database network failure or the entire source proof.
Verify a bounded representative retained-history workload with the existing source and recovery tests. No production-sized 30-day replay is an additional Local gate.

Each newly committed visible snapshot prompts a best-effort **complete**
five-level protobuf notification, immediately and without a second Kafka
publication. It does not guarantee delivery of every intermediate version.
Every new subscription registers before loading latest PostgreSQL committed
snapshots and suppresses duplicate/stale versions; slow subscribers use bounded
queues and are isolated. An ordinary Pod restart reuses persisted generation,
Book, latest snapshots and exact source progress. Public Instrument Sequence
must **not** be compared across changed projection histories, including a fresh isolated generation.
The public gRPC attempt occurs after PostgreSQL commits but before the Kafka
ACK; a failed broker ACK must not omit the attempt for a committed visible
version. Public sink errors are isolated and do not prevent source ACK.
Subscriber configuration is additionally bounded to 262,144 total allocated
queue-reference slots; this is not a measured Local memory-cap certification.

## Ordinary restart and failure response

Fresh generation pinning requires all five `matching.events` histories empty;
ordinary restart verifies retained Kafka history and the unchanged durable
Book/inbox/latest/progress/generation. Preserve cooperating-runtime ownership
through the dedicated PostgreSQL physical session. On incomplete source or
irrecoverable projection, remain unavailable; never invent a baseline or
reset authoritative shared state. Reconnect and bootstrap the latest
committed full Snapshot. Same-session destructive offline rebuild is outside
the current Local acceptance and operator procedure (#341). Its remaining
source retirement is separately tracked; do not invoke it as recovery.
A fresh isolated generation requires separate authorization.
Market Data is optional to trading admission; critical Risk/Account CDC
remains independent, with two workers, three Kafka brokers and RF3/minISR2.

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

Component tests do not substitute for the actual representative Local deployment, optional-service isolation and ordinary recovery required by the [UMD specification](../../../docs/plans/local-unified-market-data-spec.md).
