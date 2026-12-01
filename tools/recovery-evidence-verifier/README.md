# Recovery evidence verifier

This executable retains data checks for dependency recovery and **legacy**
Market Data Projection/Streamer rebuild evidence. ADR-0018 selects Unified
Market Data instead. The legacy evaluator cannot certify the Unified source,
PostgreSQL generation or bounded gRPC publication contract.
It uses the project's existing Jackson and JUnit libraries.
The existing diagnostic commands collect live observations, enforce resource ownership, and restore their resources.

## Build and test

```shell
./gradlew :tools:recovery-evidence-verifier:test :tools:recovery-evidence-verifier:installDist
```

The Java conventions select the JDK and quality checks.
Java CI runs the repository-wide `test` and `staticAnalysis` tasks, which
include this module's Java tests and applicable production-source analysis.
The separate Local Resource Lifecycle CI workflow runs its four selected
Shell lifecycle contracts and `tools/ci` Python tests; it does **not**
independently execute `:tools:recovery-evidence-verifier:test`.

## Check evidence

```shell
verifier=tools/recovery-evidence-verifier/build/install/recovery-evidence-verifier/bin/recovery-evidence-verifier
"$verifier" dependency postgresql REPORT_FILE
"$verifier" dependency redis REPORT_FILE
"$verifier" dependency kafka REPORT_FILE
"$verifier" cdc probe PROBE_FILE
"$verifier" cdc same-probe BEFORE_PROBE_FILE AFTER_PROBE_FILE
"$verifier" cdc evidence EVIDENCE_FILE
"$verifier" cdc baseline OUTBOX_FILE SCHEMA AGGREGATE_TYPE AGGREGATE_ID
"$verifier" cdc outbox-probe OUTBOX_FILE OUTPUT_FILE
"$verifier" market-data EVIDENCE_DIRECTORY VERDICT_FILE
```

The CDC subcommands validate or publish focused CDC evidence; the dispatcher
also supports `cdc record` and `cdc console-record` with their own input
contracts. Evidence validation does not establish a live Local end-to-end CDC PASS.

Successful commands print their checked local scope and exit with zero.
Rejected evidence and invalid arguments exit with one.
Inputs must contain one JSON object. Duplicate fields and trailing JSON are invalid.
Linked files must remain inside the evidence directory. Symlinks and path traversal are invalid.

Dependency reports use schema version 2.
Keep earlier reports as historical records. Create new evidence for the current source instead of changing old reports.

## Responsibility boundaries

| Operation | Necessary rules | Runtime owner |
| --- | --- | --- |
| Dependency | Pod or worker fault identity, PostgreSQL durable storage and marker, Redis disposable state, Kafka storage, ISR and catch-up | `run-local-resilience-dependencies.sh` |
| Legacy Market Data | Seven named isolation, deterministic-rebuild, repair, and restoration checks from five retained JSON files | `KubernetesMarketDataRebuild` is retained source. The current Local `RestingBuyKubernetesTest` selects the Unified Market Data owner, not this legacy scenario. |

Exact claim sentences, copied summary fields, and unused report readers are absent.
The focused Kubernetes Connect worker-loss verifier and its exclusive commands
were retired by Issue #202. Their original reports remain historical
evidence, not inputs supported by this executable.

The standalone Query placement verifier and its report-shape fixtures were
retired under Issue #202. The earlier Query deployment runner observed Pod
health, identity and authenticated serving during a Redis-outage scenario.
**That scenario is historical:** selected Local Query has Redis disabled, and
the current `RestingBuyKubernetesTest` observes PostgreSQL-backed serving,
replay and authorization behavior instead.

## Market Data verdict

The Market Data command reads `critical-before.json`, `critical-after.json`, `baseline-snapshot.json`,
`rebuilt-snapshot.json`, and `restoration.json` from the supplied evidence directory.
It writes the existing `status` and seven-entry `checks` JSON contract.
The check names remain `criticalConsumerIsolation`, `deterministicRebuild`, `redisRepair`,
`projectionRestored`, `streamerRestored`, `matchingIsolation`, and `criticalConsumersRestored`.

Successful evaluation exits zero. Failed checks write a FAIL verdict and exit one.
Missing or malformed input and output errors exit one.
The command removes an earlier destination before reading evidence, so invalid input cannot preserve an earlier PASS there.
The destination cannot use one of the five input names.
Required snapshot fields and consumer progress arrays must exist. Equal missing facts cannot establish success.
Numeric JSON representations compare by value. Array order and business values remain significant.
Snapshot observation fields outside the ten business fields do not affect deterministic equality.

The historical Projection/Streamer Jupiter path used this evaluator against
run-owned evidence and required successful environment restoration. The
current Local Unified path needs its own source-history and recovery proof.
The evaluator does not independently prove current source, image, namespace identity, or live recovery.

## Scope

Fixture tests establish local regression coverage.
They do not establish a new deployed recovery, aggregate certification, or production HA result.
The [E assessment](../../docs/plans/archive/category-e-reassessment.md) records each migration, deletion, and retained responsibility.
