# Complete Local verification

## Spec-level acceptance policy

Apply the ticket-specific L0–L3 acceptance criteria in owning Issues. Preserve domain and safety assertions and genuine prerequisites. Backend acceptance is not Client or product release certification.

| Level | Decisive evidence |
| --- | --- |
| L0 | Focused unit tests, compilation and applicable static analysis |
| L1 | Real Module/dependency, transaction, authorization and failure contracts |
| L2 | Deployed cross-module behavior, public protocol and relevant recovery |
| L3 | Complete backend deployment and the owning Spec's representative business acceptance |

Accept implementation tickets at the necessary level without waiting for an
unrelated Spec. When the implementation tickets pass,
complete the Spec's integration ticket (if present), independent required
reviews, full backend deployment and source-bound acceptance. Share compatible
deployment and regression evidence between Specs, accounting for changed
dependencies; do not combine incompatible generations or skip required proof.
Normal builds may use caches. Use cold builds for actual build/toolchain
qualification or a diagnosed cache problem, not every Spec.

For L2/L3, choose the smallest owned initial state that can falsify the
contract. A new namespace alone does not isolate shared PostgreSQL roles,
Kafka topics/groups/transactional IDs, Connect internal topics or slots,
cluster-scoped resources, or retained PVs. For first bootstrap, prefer new
scenario-owned dependency instances/PVCs with empty data and normal
provisioning; verify actual source identity and baseline before the workload.
For recovery, preserve the original authoritative Kafka/PG/PVC/session state,
then prove Kafka fencing, replay and durable convergence. Never reset offsets,
alter retained ownership resources or reset shared data to make a failure pass.
A fresh cluster may be appropriate
for cluster lifecycle qualification or when simpler than safe state isolation,
subject to operator ownership of Local bootstrap.
Follow the [Local lifecycle](../development/development-workflow.md#incremental-local-kubernetes-development);
do not add a generic reset framework. Clean up only owned resources.
Fresh-state Local Jupiter scenarios require the
[persistent Local cluster](#persistent-local-cluster).

Select the native verification entry points required by the owning ticket or
Spec. Existing native test owners and CI checks remain unchanged.

The complete core backend scenario includes public FIX, durable state, recovery,
authorization and diagnostic outage assertions. Its required observability evidence
is native PromQL and TraceQL through Grafana during the real workload, before
diagnostic shutdown: fresh Java scrapes, five Native partitions, Risk CDC metrics,
Gateway transition counter increments bracketing the independently audited critical
Persistence fault, and representative traces of the admission RPC chain, Query
execution read, Persistence consumption, UMD subscription and successful Native recovery.
The scenario stops its diagnostic stack once and proves continued trading and
projection correctness against business authorities. Diagnostic images use native
kubelet acquisition; diagnostic readiness must not gate business startup.
Missing diagnostic evidence blocks the owning observability issues, not the
independent business correctness claim. The focused Risk-only scenario excludes diagnostics.

## Persistent Local cluster

Local verification has one infrastructure lifetime: the operator-owned
`simplematch-local` cluster. Only the Hosted business runner creates and
deletes a private cluster. Both use the same four-node topology and original
domain assertions. Preserve State and Fresh State are scenario/operation
requirements, not Gradle switches.
Reuse the authorized Local cluster by default and serialize fixed-tag runs.
Other clusters and namespaces are not prohibited by verification.
Never rename, adopt or delete the protected canonical `simplematch-live`,
a retained failed run or any foreign cluster.

### One-time operator bootstrap

Only proceed if the owner authorizes creating the persistent cluster.
Use a private
operator kubeconfig at a new path:

```sh
export DOCKER_CONTEXT=default KIND_EXPERIMENTAL_PROVIDER=docker
```

```sh
umask 077
mkdir -p "$HOME/.kube"
export LOCAL_KUBECONFIG="$HOME/.kube/simplematch-local"
test ! -e "$LOCAL_KUBECONFIG" && \
  kind create cluster --name simplematch-local \
    --config deploy/kind/local-four-node.yaml --kubeconfig "$LOCAL_KUBECONFIG"
```

Only after creation succeeds:

```sh
kubectl --kubeconfig "$LOCAL_KUBECONFIG" --context kind-simplematch-local \
  create -f deploy/kind/local-storageclass.yaml
kubectl --kubeconfig "$LOCAL_KUBECONFIG" --context kind-simplematch-local get nodes
```

Local Java Kubernetes verification uses this operator-generated
kubeconfig directly, with explicit context `kind-simplematch-local`. It
never exports, modifies or deletes it. The operator must confirm actual ownership,
not infer it from a name.
No registry or canonical cluster operation is required for native image import.

### Repeated Fresh State verification

```sh
./gradlew --no-configuration-cache :tests:kubernetes:kubernetesTest
```

The runner reuses the authorized Local cluster on a local Docker Unix socket,
with its four-node topology and preinstalled StorageClass. Image preparation does not
require Kubernetes access. Each invocation creates an independent `simplematch-run-<runid>`
namespace, Kafka/PG/Connect/PVC/session state and original business witnesses.
Only namespaced scenario resources are allowed. Cleanup uses the original
Namespace UID and resourceVersion in native DeleteOptions; waits for namespace
deletion and relies on native StorageClass reclamation. It never deletes the
persistent cluster or inspects unrelated namespaces and PVs. Unresolved
owned cleanup blocks acceptance. This is a fresh-state test,
not a command that leaves a running developer backend. Never use it as a
deployment-only or retain-test-resources interface.

### Preserve State and infrastructure-only replacement

For an already provisioned, explicitly owned developer namespace, rebuild
only the affected image, load it into `simplematch-local`, and use native
rollout on the owning Deployment/StatefulSet. Preserve its Kafka, PG, required
dependency PVCs and session state; require compatibility and the relevant domain
checks. See the [incremental workflow](../development/development-workflow.md#incremental-local-kubernetes-development).
For example, for a compatible Risk change in an already running,
operator-owned namespace whose Risk workload uses the native
`simplematch/risk-service:local` image, check the exact namespace and image
first, then rebuild only that service.

Use the original CNB image directly, without a flattened transfer copy.
The following is an operational procedure, not a receipt of a successful
Preserve State rollout. Fresh-state verification does not certify state
preservation:

```sh
# Set OWNED_NAMESPACE to the operator-confirmed existing namespace.
kubectl --kubeconfig "$LOCAL_KUBECONFIG" --context kind-simplematch-local \
  -n "$OWNED_NAMESPACE" get deployment risk-service \
  -o jsonpath='{.spec.template.spec.containers[*].image}'
bash -c './gradlew :services:risk-service:bootBuildKubernetesImage'
kind load docker-image --name simplematch-local simplematch/risk-service:local
kubectl --kubeconfig "$LOCAL_KUBECONFIG" --context kind-simplematch-local \
  -n "$OWNED_NAMESPACE" rollout restart deployment/risk-service
kubectl --kubeconfig "$LOCAL_KUBECONFIG" --context kind-simplematch-local \
  -n "$OWNED_NAMESPACE" rollout status deployment/risk-service
```

Use the same authorized Docker context throughout. Do not run this example
against a test-owned namespace, a registry-digest workload, or an
incompatible schema/session. If the deployed image reference differs, use
its actual supported image transport and update the owning manifest.
Readiness alone does not prove the domain contract; perform the affected
business checks after the rollout.

The current Jupiter runner does not provision a permanent developer backend
or apply a rollout to someone else's namespace. Existing developer state is
not a fresh-state prerequisite or cleanup target. For an authorized manual
reset, quiesce writers and delete only the exact namespace generation using
native Kubernetes UID-preconditioned deletion. Do not reset individual
topics, consumer offsets or tables.

For a true fresh-cluster contract, the operator separately authorizes the
infrastructure lifetime and follows the one-time native bootstrap.
The same verification entry points then exercise that
cluster. Local verification never creates or deletes the cluster.
Operator serialization remains required.
Source and API-boundary tests are not deployed lifecycle qualification.

## Formal verification: prerequisites and scope

Run formal verification from a clean, committed worktree. The operator
records its Git revision and keeps source and approved inputs unchanged.
Do not use task exclusions or test filters for complete acceptance.
Use the `ci-messaging` preset, `backend-acceptance` scenario, authorized Local Kind,
and Native Docker `default` context. Set up the native toolchains normally;
their actual build and execution failures propagate directly. Focused tests
may run on candidate source. No separate source or toolchain attestation
is required. The selected artifact's actual content SHA and Matching session
digest remain mandatory business identities.

Required workloads and business/recovery tests must complete normally. Kubernetes resource declarations remain deployment configuration, not a separate memory-evidence gate.

The messaging-enabled Native CTest suite owns its disposable Kafka broker
and private source topics without a Kubernetes fixture. CTest creates
and cleans these resources through required setup/cleanup tests; do not
pre-provision a broker or export fixture values for formal acceptance.
See [Native verification](native-verification.md#isolated-kafka-broker-tests)
for the exact ownership and failure contract. Full Native also selects the
approved artifact tests. Missing inputs or incomplete fixture setup fail
the selected tests. Never substitute a shared or canonical resource.

## Execute and accept

Use the required [native verification entry points](#native-verification-entry-points).
Gradle/JUnit/CTest own test selection, caching and failure propagation.

- `backend-acceptance` (default) exercises the complete backend, including Unified
  outage, replay and critical FIX continuity, in one owned namespace. No separate
  Unified deployment or task is required. Gate 4 and Query R18/R19 use the
  independent offset, checkpoint, authorization, recovery and business oracles
  defined in the [Matching Local specification](../plans/matching-local-safety-and-verification.md).
  Use native offset rows directly; PostgreSQL is not Kafka source authority.
- `risk-command` independently proves direct gRPC-to-durable-Outbox/Kafka behavior;
  it is not complete backend acceptance.
- Normal bootstrap does not inject credential faults. Both scenarios retain
  missing-credential denial: Risk-only after its publication witness, complete
  backend before the initial Matching fleet and public FIX, restoring the original
  run-generated Risk credential.

Missing required behavior, filtered-out suites or incomplete cleanup do not
qualify for complete acceptance. Follow the native verification policy in
[AGENTS.md](../../AGENTS.md#verification-and-acceptance).

Local Kubernetes entry points use a fresh evidence directory and build the
selected images in that invocation. They require the exact authorized
cluster and operator kubeconfig before deployment mutations. They create
and clean only the run-owned scenario namespace; native storage reclamation,
node and image caches remain Kubernetes responsibilities. Hosted business verification
retains its separate private cluster and native Kind cleanup. Neither path
adopts retained diagnostic or canonical clusters. Resolve ownership with the
operator before starting. Serialize isolated Native Kafka and business lifecycles;
do not execute independent live lifecycles concurrently.

Follow the [native image transport and recovery policy](../operations/local-resource-lifecycle.md#kind-worker-image-execution-and-recovery)
and the fixed `verification-local` tag and serialization policy in AGENTS.md.
This tag is distinct from canonical `:local`; do not retag or rebuild verification
images concurrently across worktrees sharing the Docker engine.
Normal Docker, CNB and BuildKit caches are permitted; Gradle cache flags do not
control these caches. Hosted uses native caches within the same job, without
cross-run image caching, and retains its existing build ordering and resource
budget. Native task dependencies connect image preparation, builds and live
tests without custom build-input receipts. Actual Hosted qualification remains required.

Only report **complete Local PASS for the tested source** after
all required native entry points for the owning Spec succeed, mandatory
assertions execute, and cleanup is confirmed. A WIP run is evidence for that worktree, not proof of the
committed HEAD or a final commit-specific certification. If source, image identity,
runtime or evidence changes invalidate a required result, rerun the affected
verification; do not combine incompatible generations or interrupt a formal run
with source changes. Reuse only independently attributable evidence whose relevant
inputs, dependencies and acceptance scope remain compatible. Preserve failed-run
details before exact run-owned teardown, including any ownership uncertainty;
missing diagnostics never establish cleanup.

### Disk budget and durable evidence

Treat `out/` as disposable working space, not a historical evidence archive.
Before a verification campaign, check available disk space and the expected
Native build, Gradle, Docker, and cluster footprint. Reuse one required Native
build preset and existing incremental outputs within the current run. Avoid
duplicate build trees, bundled log archives, copied JUnit XML, and whole-cluster
diagnostic dumps unless a specific failure needs them. Prefer test summaries,
bounded failure diagnostics, and direct CLI observations over bulk log capture.

At milestone acceptance or when a material unresolved blocker needs tracking,
post a redacted, self-contained receipt directly to its owning GitHub Issue:
source and image identity, exact command,
run-owned resource identity, assertions executed, counts, PASS/FAIL/UNVERIFIED,
failure cause or uncertainty, and the native cleanup result.
Keep raw diagnostics only while investigating; after any required Issue receipt
is confirmed, remove the run-owned `out/` artifacts, including generated builds
and cached evidence. Do not preserve a second local copy, archive, or
`out/records` bundle. Diagnose failures using native output; retain evidence
temporarily while the cause is being investigated and record material
unresolved blockers only on the owning Issue. Removing
build output trades disk space for a later rebuild and cannot be interpreted as
test success or cleanup of Docker/Kubernetes resources.

### Disposable verification lifecycles

Select the required Native fixture and business lifecycle separately and run them
serially. No separate cluster or mandatory global campaign is required. The
business scenario must establish its own source/image identity and initial state.
In-process FIX scenarios use the same authenticated QuickFIX/J session directly;
native FIX session stores survive recovery. No verification-generated receipt or
release files coordinate the scenarios. The independent external admission smoke
task remains available.

## Matching-specific requirements

The single maintained [Matching Local safety, functionality and verification plan](../plans/matching-local-safety-and-verification.md)
defines the current ownership, Kafka, replay, ordinary replacement, hard-crash
recovery and future promotion boundary. This runbook owns **how** the required
Local tasks run; it does not maintain a second Matching acceptance policy.
Normal replacement positive evidence does not turn a failed later SIGKILL
recovery assertion into a passing JUnit task. The required deployed recovery
contract remains mandatory at the owning Spec's seam; optional transactional
research is not substituted for that evidence.

## Native verification entry points

| Scope | Entry point |
| --- | --- |
| Native CMake/CTest | `cmake --preset ci-messaging && cmake --build --preset ci-messaging && ctest --preset ci-messaging` with isolated Kafka fixture |
| CDC publication and transport faults | `./gradlew verifyOutboxPublicationAndRecovery` |
| Database authority and integrity, Query integration | `./gradlew :tests:architecture:test :services:trading-query:test` |
| Java quality and manifest contracts | `./gradlew check -x test :tests:kubernetes:manifestTest` |
| Java owner tests | `./gradlew :services:<owner>:test` (or the owning shared/tool module) |
| Selected run-owned Kubernetes scenario | `./gradlew :tests:kubernetes:kubernetesTest` (`BackendAcceptanceKubernetesTest`) |

Read [deployment preflight](../development/development-workflow.md#deployment-tests)
before any cluster, fault injection or cleanup. Complete backend acceptance
requires the actual nonempty, unskipped JUnit scenario, including Unified isolation. Runtime deployment failures are not remedied by lowering
requirements or replacing behavioral tests with manifest checks.

## Verification boundaries and reference material

The Local acceptance contract does not establish external HA, Staging/Production behavior, production latency, sustained capacity or a
production FIX counterparty. The selected topology is described in
[ADR-0018](../adr/0018-single-five-owner-topology-and-market-data-service.md);
source and runtime consistency requirements are described in
[ADR-0020](../adr/0020-native-verification-gates-not-custom-verdicts.md).
