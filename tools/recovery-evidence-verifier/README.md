# Recovery evidence verifier

This executable retains dependency recovery and CDC publication checks.
Legacy Market Data Projection/Streamer verdict handling was retired after its
focused tests passed; current Local verification uses Unified Market Data.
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

## Scope

Fixture tests establish local regression coverage.
They do not establish a new deployed recovery, aggregate certification, or production HA result.
The [E assessment](../../docs/plans/archive/category-e-reassessment.md) records each migration, deletion, and retained responsibility.
