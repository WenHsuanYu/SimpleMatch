# Native verification gates are the acceptance authority

Status: Accepted; Local acceptance remains subject to the current L0–L3
policy, runbook and actual source-bound results.

## Decision

Verification success comes from **executed assertions and native task outcomes**:
Gradle/JUnit for Java and deployed scenarios, CMake/CTest for Native C++,
blocking static analysis, manifest validation and focused domain checks.
Logs are diagnostics, not additional business-success verdicts.
A failed, empty, skipped, filtered-out or
incompletely cleaned-up required scenario cannot become a PASS through a
separate report or metadata file.

The ordinary developer Local entry point requires no custom Gradle `-P`
inputs; exceptional verification should require at most two manually supplied
values. Necessary toolchain setup, runtime preflight and ownership proofs
remain mandatory. The messaging-enabled Native tests obtain their isolated
Kafka and Lease fixtures from CTest's native fixture lifecycle without operator
configuration or an additional bespoke verdict interface.

The project has no pre-release compatibility obligation to obsolete report
schemas. Do not add duplicate success receipts, snapshot-only comparisons,
JUnit/Gradle verdict parsers or historical PASS reuse when the owning test
already observes the behavior. Keep files **required for real subprocess
coordination, safety identity, reproducible build inputs, pre-send audit or
bounded failure diagnostics**. Native tool-generated JUnit XML is permitted.
Retire existing and avoid new verification-generated JSON files, including
temporary diagnostics, fixtures and handoffs, unless the owner explicitly
agrees to their necessity. Existing consumers do not establish an exception.
Native JSON protocol data may be consumed directly without a report file.

## Current verification ownership

- Select the required Java owners using native `test` and `check`, the concrete
  `:tools:kubernetes-tests:manifestTest`, `nativeTest`, database authority tests,
  `verifyOutboxPublicationAndRecovery` and `:tools:kubernetes-tests:kubernetesTest`
  at the owning ticket or Spec's decisive seam. Formal acceptance
  requires clean committed and stable source, all required assertions and
  successful run-owned cleanup. Operators enforce source stability and
  serialize fixed-tag runs on a shared Docker daemon without an OS lease. See the
  [Local runbook](../verification/local-production-like-certification.md).
- `nativeTest` invokes native CMake/CTest with no-tests failure and writes
  native JUnit evidence. Native labels select the approved artifact and Kafka
  scopes. CTest schedules setup/required/cleanup for the seven real Broker and
  Lease witnesses, with `RESOURCE_LOCK` for their shared topics. Setup and
  cleanup failures propagate through CTest; unrelated tests may execute in
  parallel. No custom skip-count monitor. The temporary Lease API cluster is
  distinct from business acceptance and must not overlap its Kind lifecycle.
- Hosted GitHub Actions retains its independent, focused test owners rather
  than claiming complete-Local certification. Workflow failure propagates
  from actual verification tasks. See [Focused CI](../verification/focused-ci-contract.md).
- CDC test owners assert outbox/Kafka/Connect results directly; final success
  and failure report JSON files are not acceptance authority.
  See [CDC verification](../verification/cdc-publication-verification.md).
- Kubernetes Risk, critical consumer, Query, Unified and FIX scenarios retain
  their actual JDBC/Kafka/gRPC/HTTP/FIX/domain assertions in the selected
  JUnit owners; success-only field snapshots are not required to determine
  acceptance. Any generated JSON file for observations or hand-off requires owner approval.

## Resource authorization is independent of verdicts

The Local Kubernetes verification runner uses only the operator-authorized
`simplematch-local` cluster and explicit operator kubeconfig.
The fresh-state runner owns only its new scenario namespace,
not existing developer data or the cluster. Preserve State is a native
rollout/recovery operation, not another mode. Follow the
[Local lifecycle](../development/development-workflow.md#incremental-local-kubernetes-development).
Only the Hosted business runner creates a private disposable cluster. A crash
or partial creation without sufficient platform identity evidence fails closed
and requires targeted inspection; never adopt a manually managed cluster.

Direct namespace teardown outside the disposable kind lifecycle requires the
exact nonblank UID from creation and native Kubernetes deletion preconditions.
Require native namespace deletion and rely on native storage reclamation.
Never force-delete PVs to obtain a passing result. Neither Local nor Hosted
requires an empty cluster inventory. The persistent path leaves Nodes and
native image caches intact.
For Hosted disposable kind, delegate cleanup to `kind delete cluster` with the
run-specific name, explicit Docker context and private kubeconfig after
successful creation. Do not adopt or delete an incomplete creation on an
ownership guess. Separately created Docker fixtures use the original daemon
and exact full container ID returned at creation. An ownership refusal,
failed cleanup or unresolved residual resources cannot be a PASS. Preserve
independent business fault identities, not a generic node/volume inventory.
Native support files and private fixture coordination are allowed while owned
by the run; no secondary success verdict is persisted.

## Kafka Connect readiness and registration

The selected Connect worker REST API is the authoritative observation.
When registration reaches its REST observation stage, it compares
**each expected configuration field** against
`GET /connectors/{name}/config`, and waits for the connector and a nonempty
**array** of task states to be `RUNNING`. Pause/resume likewise
requires the connector and every task to reach the requested state.
Missing, malformed, mixed or failed task states do not converge; an exit
code or a persisted polling snapshot cannot override actual REST state.
An initial registration `POST` transport timeout now enters bounded
read-only reconciliation: the connector must become visible, its configuration
must match, and every task must reach `RUNNING`. The POST is never retried.
Other command failures still fail closed, and a timed-out POST does not prove
registration success.

## Acceptance boundaries

Preserve the
per-owner runtime/migrator identities, mTLS, source generation and
bootstrap/migration/grant requirements in
[ADR-0019](0019-postgresql-bootstrap-role-and-schema-ownership.md).
The Unified source oracle must independently verify provenance and durable
checkpoints.
Do not bypass preflight guards, narrow required test selection, or claim a
full Local PASS from focused tests. The current L0–L3 policy does not
require a global Fresh Kind campaign for Spec closure.
The actual Hosted and full Local results remain source- and run-specific;
an ADR describes required behavior, not an execution receipt.
