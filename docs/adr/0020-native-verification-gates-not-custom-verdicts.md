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

- `verifyAll` selects required Java owners, including approved Local artifact
  tests, `staticAnalysis`, `manifestCheck`, `nativeTest`, `verifyDependencies`
  and `verifyKubernetes` through native task dependencies. Formal acceptance
  requires clean committed and stable source, all required assertions and
  successful run-owned cleanup. Operators enforce source stability and
  serialize fixed-tag runs on a shared Docker daemon without an OS lease. See the
  [Local runbook](../verification/local-production-like-certification.md).
- `nativeTest` invokes native CMake/CTest with no-tests failure and writes
  native JUnit evidence. Native labels select the approved artifact and Kafka
  scopes; selected tests fail when required fixtures are missing. Kafka
  integration tests use CTest `RESOURCE_LOCK` for their shared fixture;
  unrelated tests may execute in parallel. No custom skip-count monitor.
- Hosted GitHub Actions retains its independent, focused test owners rather
  than claiming complete-Local certification. Workflow failure propagates
  from actual verification tasks. See [Focused CI](../verification/focused-ci-contract.md).
- CDC test owners assert outbox/Kafka/Connect results directly; final success
  and failure report JSON files are not mandatory secondary verdicts.
  Unconsumed pre-send progress writers and their exclusive tests are retired.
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
cleanup requires the original Docker daemon and the exact full container IDs
captured after successful kind creation and canonical node inventory validation.
Subsequent inspections must preserve those identities and kind labels. Cleanup
uses full container IDs, never cluster names as deletion authority. When the
cluster API is reachable, its original UID must also match. Release of private
cleanup authority requires observed absence of nodes and recorded volumes after
deletion; failed reads or residual resources cannot be interpreted as success.
An ownership refusal is distinct from an operational cleanup failure; neither
is a successful verification. No additional ownership metadata is persisted.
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
An initial registration `POST` transport timeout now enters bounded
read-only reconciliation: the connector must become visible, its configuration
must match, and every task must reach `RUNNING`. The POST is never retried.
Other command failures still fail closed, and a timed-out POST does not prove
registration success. This recovery has focused tests, not a deployed-run PASS.

## Incomplete acceptance

The current `resting-buy` deployment preflight rejects the existing shared
PostgreSQL credentials for Unified Market Data. The #285 implementation
must establish per-owner runtime/migrator identities, mTLS, pinned source
generation and an attested bootstrap/migration/grant sequence before the
deployed Local acceptance path can run. Do not bypass this guard, narrow test
selection, or claim a full `verifyAll` PASS from focused tests.
The Unified Kubernetes image assertion and source SQL now target the dedicated
image and `unified_market_data` schema. The source oracle compares the
independently computed provenance SHA-256 with the persisted checkpoint and
handles the fresh V1 zero-offset checkpoints. Focused tests pass, but the
Kubernetes snapshot call remains on the legacy plaintext observer despite
the new mTLS-capable observer API; its run-owned certificates and scenario
wiring remain blocked by #285. These partial corrections cannot establish
deployed acceptance or justify skipping required tests.
The actual Hosted and full Local results remain source- and run-specific;
an ADR describes required behavior, not an execution receipt.

The detailed migration/retirement rationale and earlier acceptance evidence
are preserved in the
[archived transition record](archive/0020-native-verification-migration-record.md).
They are not current operating requirements.
