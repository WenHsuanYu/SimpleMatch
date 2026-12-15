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

Use the [incremental development loop](../development/development-workflow.md#incremental-local-kubernetes-development).
For L2/L3, choose the smallest owned initial state that can falsify the
contract. A new namespace alone does not isolate shared PostgreSQL roles,
Kafka topics/groups/transactional IDs, Connect internal topics or slots,
cluster-scoped resources, or retained PVs. For first bootstrap, prefer new
scenario-owned dependency instances/PVCs with empty data and normal
provisioning; verify actual source identity and baseline before the workload.
For recovery, preserve the original authoritative Kafka/PG/PVC/session state,
then prove fencing, replay and durable convergence. Never reset offsets,
leases or shared data to make a failure pass. Use Fresh Kind when cluster
lifecycle itself is under test or when it is simpler than safe state isolation.
Do not add a generic reset framework or adopt a retained failed cluster.
Follow the [Local lifecycle](../development/development-workflow.md#incremental-local-kubernetes-development).
Clean up only owned resources; retain intentional development state.
Fresh-state Local Jupiter scenarios require the
[persistent Local cluster](#persistent-local-cluster).

Select the native verification entry points required by the owning ticket or
Spec. Existing native test owners and CI checks remain unchanged.

For the complete core backend business scenario, use
`./gradlew --no-configuration-cache :tools:kubernetes-tests:kubernetesTest`.
This selects the single complete Local profile, including its standard diagnostic
deployments, and retains public FIX, durable state, recovery and authorization
assertions. Diagnostic images use native kubelet acquisition without blocking
business startup on diagnostic readiness. Before the single diagnostic outage,
the scenario queries Grafana's provisioned Prometheus and Tempo datasources
using the existing real workload. Fresh Java scrapes, five Native partitions,
Risk CDC metrics and Gateway transition counter increments bracket the
independently audited critical Persistence fault. Representative traces include
the admission RPC chain, Query execution read, Persistence consumption, UMD
subscription and successful Native recovery. Then it stops the owned diagnostic
stack once and verifies continued trading and projection correctness against
business authorities. Diagnostic qualification is separate from business
correctness; missing required evidence blocks the owning observability issues.
The focused Risk-only fixture excludes diagnostics.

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

Local Java and Native Lease verification use this operator-generated
kubeconfig directly, with explicit context `kind-simplematch-local`. They
never export, modify or delete it. The operator must confirm actual ownership,
not infer it from a name.
No registry or canonical cluster operation is required for native image import.

### Repeated Fresh State verification

```sh
./gradlew --no-configuration-cache :tools:kubernetes-tests:kubernetesTest
```

Repeat this command after a completed run to reuse the same Nodes. The runner
selects that cluster on a local Docker Unix socket, with the existing
four-node topology and preinstalled StorageClass. Image preparation does not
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
rollout on the owning Deployment/StatefulSet. Preserve its Kafka, PG, PVC,
Lease and session state; require compatibility and the relevant domain
checks. See the [incremental workflow](../development/development-workflow.md#incremental-local-kubernetes-development).
For example, for a compatible Risk change in an already running,
operator-owned namespace whose Risk workload uses the native
`simplematch/risk-service:local` image, check the exact namespace and image
first, then rebuild only that service.

This example retains the normalization workaround for Preserve State until
an original-image native import and rollout have been qualified in an
authorized existing deployment. A successful fresh-state verification or
archive import does not establish that qualification:

```sh
# Set OWNED_NAMESPACE to the operator-confirmed existing namespace.
kubectl --kubeconfig "$LOCAL_KUBECONFIG" --context kind-simplematch-local \
  -n "$OWNED_NAMESPACE" get deployment risk-service \
  -o jsonpath='{.spec.template.spec.containers[*].image}'
bash scripts/build-local-images.sh --service risk-service --tag local-boot
docker --context default build --platform linux/amd64 \
  --file deploy/docker/Dockerfile.kind-normalized \
  --build-arg SOURCE_IMAGE=simplematch/risk-service:local-boot \
  --tag simplematch/risk-service:local .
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
The `kubernetesMode` parameter and former `simplematch-verification` target
are retired, not aliases. Operator serialization remains required.
Source and API-boundary tests are not deployed lifecycle qualification.

## Formal verification: prerequisites and scope

Run formal verification from a clean, committed worktree. The operator
records its Git revision and keeps source and approved inputs unchanged.
Do not use task exclusions or test filters for complete acceptance.
Use the `full-native-dev` preset, `backend-acceptance` scenario, authorized Local Kind,
and Native Docker `default` context. Set up the native toolchains normally;
their actual build and execution failures propagate directly. Focused tests
may run on candidate source. No separate source or toolchain attestation
is required. The approved artifact SHA and Matching session digest remain
mandatory business inputs.

Required workloads and business/recovery tests must complete normally. Kubernetes resource declarations remain deployment configuration, not a separate memory-evidence gate.

The messaging-enabled Native CTest suite owns its disposable Kafka broker
and private source topics. Only its Driver test additionally requires a
run-owned Lease namespace in the authorized Local cluster. CTest creates
and cleans these resources through required setup/cleanup tests; do not
pre-provision a broker or export fixture values for formal acceptance.
See [Native verification](native-verification.md#isolated-kafka-broker-tests)
for the exact ownership and failure contract. Full Native also selects the
approved artifact tests. Missing inputs or incomplete fixture setup fail
the selected tests. Never substitute a shared or canonical resource.

## Execute and accept

Select the required Java owner tests, quality and manifest checks, Native
CMake/CTest, PostgreSQL/CDC, FIX protocol and artifact contract tests
and deployed business scenarios according to the owning Spec. Use the native
entry points below; select `full-native-dev` for full Native coverage and
`backend-acceptance` (the default) for the complete core backend, including
diagnostic qualification and outage. Retired Market Data Streamer/Projection
coverage must not be restored. Gradle/JUnit/CTest own selection, caching and
failure propagation.
The complete Backend Acceptance scenario executes Unified outage, replay and critical
FIX continuity in its existing owned namespace. No separate Unified deployment
or task is required. The Risk-only scenario remains an independent direct
gRPC-to-durable-Outbox/Kafka witness and does not constitute complete acceptance.
Normal business bootstrap deploys the selected workloads without injecting
credential faults. The Risk-only scenario verifies missing-credential denial
after its publication witness; the complete Local scenario explicitly verifies
denial and restores the original run-generated Risk credential
before observing the initial Matching fleet and exercising public FIX.
All retain the existing denial oracle.
Gate 4 runs two representative FIX waves without an intermediate Kafka
drain prerequisite. Once both waves complete, compare the complete native
offset CLI rows to the expected final five-partition boundary and verify
stable committed positions and read-committed source evidence. Query replay
requires a fresh Account source with five zero earliest offsets and settled
checkpoint candidates independently matched to the complete native latest
rows before reset. Its administrative Account group reset targets zero and
requires exact committed readback before restart. The V3 paused Account
fixture similarly requires settled checkpoints matched to native latest rows;
only the two seed partitions advance by one before restart. Neither case
parses native source offset rows or treats PostgreSQL as source authority.
Independent durable checkpoint, business and applicable consumer
acknowledgement oracles remain. Arbitrary retained prefixes or pre-existing
and concurrent backlog are outside this representative fixture.
Both policy replacements retain authorization checks; the stopped-window
Account publication and durable catch-up run once during V3.
Missing required behavior, filtered-out suites, or incomplete cleanup do not
qualify for complete acceptance. There is no second result monitor or JSON verdict.

Local Kubernetes entry points use a fresh evidence directory and build the
selected images in that invocation. They require the exact authorized
cluster and operator kubeconfig before deployment mutations. They create
and clean only the run-owned scenario namespace; native storage reclamation,
node and image caches remain Kubernetes responsibilities. Hosted business verification
retains its separate private cluster and native Kind cleanup. Neither path
adopts retained diagnostic or canonical clusters. Resolve ownership with the
operator before starting. Serialize Native Lease and business lifecycles;
do not execute independent live lifecycles concurrently.

Image builds and platform-image pulls select `linux/amd64`. Local and Hosted
invocations allow reuse of Docker layers, CNB caches and
ordinary BuildKit cache mounts. The outer Gradle invocation's build and
configuration cache flags do not control Docker/CNB caches. Retire the custom
cold-image option; use native build-tool options when diagnosing a specific
cache or toolchain problem. Hosted uses the native caches within the same job,
without a cross-run image cache. Its existing CNB normalization and image
build ordering remain in place. Docker and kind own image export and import.
The ordinary Kubernetes `IfNotPresent` policy
and actual workload readiness, Job completion and business assertions establish
execution. There are no synthetic image execution Pods, independent OCI
parsers, or repeated CRI image-ID checks. Native task dependencies connect
image preparation, builds and live tests; no build-input receipt is written.
Matching's session image digest remains a business protocol input.
The fixed `verification-local` tag is separate from the canonical `:local`
tag. There is no OS lease. The operator must run these invocations serially
across worktrees sharing the Docker engine, without retagging or rebuilding
the verification images concurrently.

Only report **complete Local PASS for the tested source** after
all required native entry points for the owning Spec succeed, mandatory
assertions execute, and cleanup is confirmed. A WIP run is evidence for that worktree, not proof of the
committed HEAD or a final commit-specific certification. If the source,
image identity, runtime or evidence changes, restart
verification rather than combining partial runs. Preserve failed-run details
and any ownership uncertainty; never infer successful cleanup from missing
diagnostics.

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

Select the required Native fixture and business lifecycle separately; run
them serially. No separate #285/#267/#268
cluster or mandatory global campaign is required. The selected business
scenario must establish its own source/image identity and initial state.
The selected `BackendAcceptanceKubernetesTest` exercises fresh dependency bootstrap,
the approved five-owner bounded FIX load, and recovery, UMD and durable
business assertions in one run-owned lifecycle. In-process FIX scenarios use
the same authenticated QuickFIX/J session directly. Native FIX session stores
survive recovery; no verification-generated receipt or release files coordinate
the scenarios. The former prepared and retained-session opt-in tasks are retired.
The independent external admission smoke task remains available.
Do not suppress required deployed assertions. Spec acceptance uses the
source-compatible evidence policy above. Preserve failure diagnostics before
exact run-owned teardown, record milestone acceptance and material unresolved
blockers on the owning Issues, and remove temporary `out/` outputs when no
longer needed.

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
| Native CMake/CTest | `./gradlew nativeTest -PnativePreset=full-native-dev` with isolated Kafka fixture |
| CDC publication and transport faults | `./gradlew verifyOutboxPublicationAndRecovery` |
| Database authority and integrity, Query integration | `./gradlew :tools:dependency-tests:test :services:query-service:test` |
| Java quality and manifest contracts | `./gradlew check -x test :tools:kubernetes-tests:manifestTest` |
| Java owner tests | `./gradlew :services:<owner>:test` (or the owning shared/tool module) |
| Selected run-owned Kubernetes scenario | `./gradlew :tools:kubernetes-tests:kubernetesTest` (complete core) or add `-PkubernetesScenario=risk-command` for the focused witness |

Read [deployment preflight](../development/development-workflow.md#deployment-tests)
before any cluster, fault injection or cleanup. Complete backend acceptance
requires the actual nonempty, unskipped JUnit scenario, including Unified isolation. Runtime deployment failures are not remedied by lowering
requirements or replacing behavioral tests with manifest checks.

## Verification boundaries and reference material

The Local acceptance contract does not establish external HA, Staging/Production behavior, production latency, sustained capacity or a
production FIX counterparty. The selected topology is described in
[ADR-0018](../adr/0018-single-five-owner-topology-and-unified-market-data.md);
source and runtime consistency requirements are described in
[ADR-0020](../adr/0020-native-verification-gates-not-custom-verdicts.md).
