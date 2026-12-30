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
remain mandatory. Under ADR-0023, the messaging-enabled Native tests obtain
their isolated Kafka fixture from CTest's native fixture lifecycle without
operator configuration or an additional bespoke verdict interface.

### Accepted refinement

Backend Acceptance is the default `kubernetesTest` scenario, named
`backend-acceptance`. Focused Risk Command Verification retains the explicit
`risk-command` selector, including in Hosted CI. The `resting-buy` selector is
retired without an alias; the native task and existing scenario assertions are unchanged. The
current executable entry points are documented in the Local runbook.

Reduce acceptance latency by removing unnecessary ordering and redundant
infrastructure verification. Preserve actual causal dependencies, ownership,
least privilege, resource capacity, business/recovery oracles and native
failure propagation. Prefer native scheduling, creation and lifecycle tools
over new orchestration abstractions. Retire redundant mechanisms only after
their necessary contracts have been verified at the decisive seam.

Tenfold acceleration is an exploratory objective, not an acceptance gate.
Compare equivalent workloads, initial state, hardware and cache conditions;
do not shorten required deadlines or reduce domain coverage to claim speedup.

Implementation and acceptance criteria:

- Rename the complete scenario, its test class and the shared backend
  deployment module to reflect their actual responsibilities. Update active
  callers and documentation together. Hosted CI must explicitly select
  `risk-command` without changing its existing test scope, runner or budget.
- Measure end-to-end wall-clock time and attribute elapsed time to image
  build, image acquisition, dependency bootstrap, application startup,
  business verification and cleanup. Prefer Gradle `--profile`, native
  command output, JUnit timings and minimal phase logging; do not introduce
  a profiler, report generator or additional performance gate.
- Remove false ordering dependencies using native Gradle task dependencies
  and Kubernetes scheduling. Independent owner migrations may be submitted
  after PostgreSQL bootstrap, subject to available capacity and verified
  schema dependencies. Preserve completion of all owner migrations before
  dependent publication setup and preserve fresh Kafka source and Open
  Barrier requirements before journal writers. Start workloads according to
  their actual prerequisites, not merely their position in a list.
- Prefer native batch creation for independent namespaced resources; retain
  create-only semantics, run identity, namespace ownership and failure
  handling for partially created batches. Do not introduce a deployment
  engine, custom DAG scheduler, executor framework or concurrency switch.
- Treat the native Job terminal condition as the normal completion authority.
  Prefer native waiting and failure diagnostics; retain bounded failure
  propagation, including Failed conditions and timeouts. Do not require
  successful Pod/exit-code evidence again merely to certify Job completion.
  Preserve the Risk verifier's independent business observation and any
  resource identity required by a domain oracle or cleanup.
- Use Docker, BuildKit, Paketo and kind's supported image and cache paths.
  Preserve platform selection, pinned inputs and Matching session identity.
  The original CNB images and native batched archive import established by
  Local execution replace the historical Docker Desktop flattening workaround.
  The owner selected the same path for Hosted CI, without retaining a
  normalization fallback. Hosted qualification still requires its actual
  workload and cleanup; Local results do not certify Hosted or an untested
  Preserve State rollout. Respect the existing memory constraints; do not add
  custom image caches, OCI checks or registry paths.
- Validate the affected native tasks and independent safety oracles before
  removing redundant tests. Run complete Backend Acceptance on equivalent
  Local inputs, confirm cleanup and compare elapsed times with the baseline.
  Perform independent Standards and Spec reviews of module-level changes.
  Remove one-time migration tests and temporary performance experiments;
  retain only decisive regressions for current contracts. Report unverified
  optimizations or evidence gaps instead of asserting a speedup or PASS.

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
  `:tests:kubernetes:manifestTest`, native CMake/CTest, database authority tests,
  `verifyOutboxPublicationAndRecovery` and `:tests:kubernetes:kubernetesTest`
  at the owning ticket or Spec's decisive seam. Formal acceptance
  requires clean committed and stable source, all required assertions and
  successful run-owned cleanup. Operators enforce source stability and
  serialize fixed-tag runs on a shared Docker daemon without an OS lease. See the
  [Local runbook](../verification/local-production-like-certification.md).
- Native verification invokes CMake/CTest directly (no root `nativeTest` Gradle task) and writes
  native JUnit evidence. Native labels select the approved artifact and Kafka
  scopes. CTest schedules setup/required/cleanup for the real Broker witnesses,
  with `RESOURCE_LOCK` for their shared topics. Setup and
  cleanup failures propagate through CTest; unrelated tests may execute in
  parallel. No custom skip-count monitor. Serialize the isolated Native
  broker fixture and business acceptance on the shared Docker daemon.
- Hosted GitHub Actions retains its independent, focused test owners rather
  than claiming complete-Local certification. Workflow failure propagates
  from actual verification tasks. See [Focused CI](../verification/focused-ci-contract.md).
- CDC test owners assert outbox/Kafka/Connect results directly; final success
  and failure report JSON files are not acceptance authority.
  See [CDC verification](../verification/cdc-publication-verification.md).
- Kubernetes Risk, critical consumer, Trading Query, Market Data and FIX scenarios retain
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
The Market Data source oracle must independently verify provenance and durable
checkpoints.
Do not bypass preflight guards, narrow required test selection, or claim a
full Local PASS from focused tests. The current L0–L3 policy does not
require a global Fresh Kind campaign for Spec closure.
The actual Hosted and full Local results remain source- and run-specific;
an ADR describes required behavior, not an execution receipt.
