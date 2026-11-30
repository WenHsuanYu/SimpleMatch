# Unified Market Data — current contract and pending decisions

This is the owning application's contract entry point. The current Local
`unified-market-data` Deployment uses the
`services/market-data-projection` Gradle module and image; the module
name is a legacy implementation detail, **not** approval to operate the
retired Market Data Projection/Streamer pipeline.

## CURRENT — Local source-backed boundary

- Source: all five physical partitions of `matching.events`, read as raw
  Kafka event bytes/keys. Proof of each valid Open Barrier and initially
  complete `matching.commands` session is separate from proving retained
  `matching.events` history. A Close Barrier completion alone proves neither
  the full retained event history nor Kafka-to-PostgreSQL reconciliation.
- State: a single PostgreSQL transaction durably records per-physical-record
  inbox identity, contiguous next offset, Book mutation, latest complete
  five-level snapshot and internal generation. No-visible-change records still
  advance durable source progress. **PG commit precedes Kafka source ACK.**
  Exact replay is idempotent. Offset gaps, source identity/fingerprint
  conflict, truncated retention or unprovable initial state fail closed
  within Market Data; they must not gate trading admission.
- Delivery: each newly committed visible view initiates a best-effort
  complete gRPC snapshot notification on port `50053`. New subscriptions
  receive latest committed state and then race-safe live updates.
  Bounded per-subscriber queues isolate slow clients. No all-intermediate-
  versions or exactly-once client receipt guarantee exists; Instrument
  Sequence may not be compared across independent rebuild subscriptions.
- Recovery: ordinary restarts reuse committed checkpoint/book/generation.
  Operator rebuild must first quiesce the writer, terminate prior streams,
  prove complete retained physical-source history and the immutable session
  boundary, verify reconstruction, then rotate to a distinct durable
  generation; the replacement process proves the source again. Never reset
  Kafka offsets, truncate critical state or use the retired second-topic
  publication/Streamer procedure.

## TARGET — unfinished accepted ADR obligations

ADR-0018 selects Unified as the **single** future Market Data runtime
across project-wide source and configuration, removing
`STANDARD_15_150` and retired Projection, Streamer, Redis, CDC Connect and
`marketdata.events` architecture. This decision is not evidence that all
legacy modules, migrations or non-Local manifests are already removed.
ADR-0019 requires an independent `unified_market_data` business schema
with its own fresh Flyway V1 migrator and non-owner runtime principal;
the current Local `market_data_projection` V6
`unified_*` tables do not satisfy that global final schema layout.
Generic PostgreSQL T01/T02 tooling supplies prerequisites, not service
business migration, object grants, wiring or deployed certification.

## Evidence and operations

Current implementation: `services/market-data-projection/src/main/`;
Local deployment: `deploy/k8s/overlays/local/`;
source tests: `services/market-data-projection/src/test/`,
`tools/kubernetes-tests/src/test/`. The retained detailed Local
operation and rebuild contract is
[Unified Market Data Local](../../docs/platform/unified-market-data-local.md).
Focused tests do not establish the full 30-day history/rebalance workload,
Gate 4/5/6 memory/fault behavior or clean-source `verifyAll`.
Do not apply the withdrawn aggregate 30,000,000,000-byte memory cap;
retain actual per-container RSS/cgroup/OOM and schedulability evidence.
The remaining design and acceptance conditions are preserved in the
**unfinished** ADR-0015, ADR-0018 and ADR-0019 in `docs/adr/`.
