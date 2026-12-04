# Native verification gates are the acceptance authority

Status: Accepted; Local deployment completion remains blocked by
[ADR-0019](0019-postgresql-bootstrap-role-and-schema-ownership.md) / #285.

## Decision

Verification success comes from **executed assertions and native task outcomes**:
Gradle/JUnit for Java and deployed scenarios, CMake/CTest for Native C++,
blocking static analysis, manifest validation and focused domain checks.
Logs and manually assembled JSON reports are diagnostics, not additional
business-success verdicts. A failed, empty, skipped, filtered-out or
incompletely cleaned-up required scenario cannot become a PASS through a
separate report or metadata file.

The ordinary developer Local entry point requires no custom Gradle `-P`
inputs; exceptional verification should require at most two manually supplied
values. Necessary toolchain setup, runtime preflight and ownership proofs
remain mandatory. The messaging-enabled Native test currently uses two
isolated Kafka fixture values, not an additional bespoke verdict interface.

The project has no pre-release compatibility obligation to obsolete report
schemas. Do not add duplicate success receipts, snapshot-only comparisons,
JUnit/Gradle verdict parsers or historical PASS reuse when the owning test
already observes the behavior. Keep files **required for real subprocess
coordination, safety identity, reproducible build inputs, pre-send audit or
bounded failure diagnostics**. Native tool-generated JUnit XML is permitted.

## Current verification ownership

- `verifyAll` selects required, nonempty and unskipped Java owners,
  `staticAnalysis`, `manifestCheck`, `nativeTest`, `verifyDependencies`
  and `verifyKubernetes`; complete Local PASS requires current committed
  source and successful run-owned cleanup. See the
  [Local runbook](../verification/local-production-like-certification.md).
- `nativeTest` invokes the configured CMake/CTest suite, rejects empty,
  failed, skipped or disabled results, and writes native JUnit evidence.
  The two Kafka C++ broker tests share an isolated one-partition topic and
  therefore a CTest `RESOURCE_LOCK`; unrelated tests may execute in parallel.
  A disposable Kafka fixture is mandatory for the messaging-enabled preset.
- Hosted GitHub Actions retains its independent, focused test owners rather
  than claiming complete-Local certification. Workflow failure propagates
  from actual verification tasks. See [Focused CI](../verification/focused-ci-contract.md).
- CDC test owners assert outbox/Kafka/Connect results directly; final success
  and failure report JSON files are not mandatory secondary verdicts.
  The retained pre-send progress record remains a real audit artifact.
  See [CDC verification](../verification/cdc-publication-verification.md).
- Kubernetes Risk, critical consumer, Query, Unified and FIX scenarios retain
  their actual JDBC/Kafka/gRPC/HTTP/FIX/domain assertions in the selected
  JUnit owners; success-only field snapshots are not required to determine
  acceptance. Failure observations and hand-off files with current consumers
  remain permitted.

## Resource authorization is independent of verdicts

An automated Local Kubernetes verification run owns **only the disposable
kind cluster it creates**. It must not adopt, reuse or delete a manually
managed or canonical cluster. A crash or partial creation without sufficient
platform identity evidence fails closed and requires targeted inspection.

Namespace teardown requires the exact nonblank UID received from the original
create response, plus native Kubernetes deletion preconditions. A label,
resource name or later GET cannot replace that creation authority. Docker
cleanup requires authoritative daemon and exact container identities, including
the creation-window boundary established through a run-owned event-anchor
volume. Release of private cleanup authority requires observed absence after
deletion; failed reads or residual nodes cannot be interpreted as success.
Before removing the event-anchor volume, the runner rechecks the same Docker
daemon and the exact native volume identity: name, driver, run label and
nonzero parseable `CreatedAt` equal to its original observation. Volume
inspection followed by deletion is **not** an atomic compare-and-delete;
identity mismatch or uncertain cleanup fails closed.
Native tool support files (such as kubeconfig, cluster config and lock) remain
allowed when automatically managed as part of the run.

## Kafka Connect readiness and registration

The selected Connect worker REST API is the authoritative observation.
When registration reaches its REST observation stage, it compares
**each expected configuration field** against
`GET /connectors/{name}/config`, and waits for the connector and a nonempty
**array** of task states to be `RUNNING`. The Market Data Projection
connector additionally requires exactly one task in its legacy connector
path; this is not the current Local Unified source. Pause/resume likewise
requires the connector and every task to reach the requested state.
Missing, malformed, mixed or failed task states do not converge; an exit
code or a persisted polling snapshot cannot override actual REST state.
An exception or timeout from the initial registration `POST` currently
propagates **before** the configuration/status reconciliation stage;
uncertain-write recovery is therefore an unresolved contract.

## Incomplete acceptance

The current `resting-buy` deployment preflight rejects the existing shared
PostgreSQL credentials for Unified Market Data. The #285 implementation
must establish per-owner runtime/migrator identities, mTLS, pinned source
generation and an attested bootstrap/migration/grant sequence before the
deployed Local acceptance path can run. Do not bypass this guard, narrow test
selection, or claim a full `verifyAll` PASS from focused tests.
The selected Unified Kubernetes verification also retains source-backed
gaps after #285 is unblocked: its image assertion expects the old Projection
image, its SQL reads `market_data_projection.unified_*` instead of the
fresh `unified_market_data` schema, and its snapshot observer opens
plaintext gRPC despite the required mTLS transport. The physical-source
oracle computes a provenance SHA-256 but does not compare it with the
persisted PostgreSQL `source_provenance_sha256` checkpoint. These remain
open verification-contract defects, not accepted coverage or a reason to
skip tests.
The actual Hosted and full Local results remain source- and run-specific;
an ADR describes required behavior, not an execution receipt.

The detailed migration/retirement rationale and earlier acceptance evidence
are preserved in the
[archived transition record](archive/0020-native-verification-migration-record.md).
They are not current operating requirements.
