# RM-1 Risk-to-Matching deployed E2E verification

The selected `./gradlew :tests:kubernetes:kubernetesTest` scenario exercises a real BUY command
through Risk admission/outbox, Debezium and `matching.commands` on the
five-partition Local topology. Its scope ends at the command topic; it does
not certify Matching execution or HA. Use the authorized Local cluster and
run-owned namespace; the Hosted runner owns its disposable Kind lifecycle.

## Ownership and design

`tests/kubernetes` owns image preparation, cluster and namespace lifecycle,
fixture provisioning, bounded diagnostics, evidence collection and cross-layer Jupiter assertions.
The existing `tests/e2e` owns typed Market Reference validation, scenario
selection, gRPC submission/reconciliation, Kafka observation, protobuf decoding and semantic checks.
The host reuses that verifier rather than duplicating its protocol assertions.

`tests/kubernetes` and `tests/e2e` own the verifier execution and setup directly.
Run ConfigMaps are immutable and contain only test inputs. Versioned Account/Risk Flyway migrations and the Risk outbox connector
remain required. The command-topic Kafka observer and Native fixture publisher
now select the five-owner Local profile; actual Local RF3 transport certification
still requires a source-bound deployed run.

The selected boundary needs no Redis, Account outbox connector or running Matching fleet. The
native Open Barrier still carries the actual built Matching image identity. Removing these unused
workloads narrows dependencies without changing the selected business assertion. Other scenarios
retain their own required deployments and interfaces.

Each run receives a fresh UUID, namespace, account and evidence directory.
The operator runs fixed-tag builds and live runs serially on the shared Docker
engine. No OS lease or build receipt is maintained. The adapter rejects existing
evidence destinations, mismatched deployment targets and invalid topology. The Matching
digest is a session input. It never adopts an older namespace or resumes an interrupted verdict.

## Preconditions and local verification

Run from the repository root with the project's Java/Gradle toolchain, Docker, kind, kubectl, Bash,
Ruby, jq, GNU tar and timeout available. The command does not install software or acquire credentials.
Image builds and initial platform-image pulls need their normal dependency network access.

Use the Native Docker `default` context with a local Unix socket. The
harness uses the explicit operator kubeconfig, so the current `kubectl` context
does not select the deployment target. Bind native Docker and Kind commands
to the selected context without changing the workstation default.

Local verification uses `~/.kube/simplematch-local` directly and never modifies it.
Only the Hosted business runner uses a private per-run kubeconfig under
`/tmp/simplematch-kubernetes-coordination`. Neither path adopts retained
or foreign clusters. If ownership cannot be proven after interrupted creation,
cleanup fails closed and the operator must inspect the exact resources manually.
Native Docker does not require Docker Desktop file sharing.

The verifier checks the selected topology and approved artifact; native tools
report actual execution failures. Static memory budgets and cgroup/RSS/OOM or JVM observations are not acceptance gates. The scenario still requires actual
scheduling, startup, business completion and native cleanup. Requests and
limits remain ordinary Kubernetes deployment configuration.

Run the offline suite and static analysis before a deployment:

```bash
./gradlew :tests:kubernetes:check --no-daemon
./gradlew :tests:kubernetes:manifestTest
```

The ordinary `test` task excludes the `kubernetes-live` tag. Its process, filesystem and real
kubectl/API-fixture tests validate adapter behavior; only `:tests:kubernetes:kubernetesTest` executes the deployed
business scenario.

## Run on the persistent Local cluster

Use Docker Context `default` (Native Docker Engine) for kind clusters and image builds.
The verifier selects this context automatically; prepare the environment once rather than
passing per-run `-P` options.
The Kubernetes context `kind-simplematch-local` is separate from the Docker context.
Verify that all kind node `/var` filesystems are disk-backed and not tmpfs.

This Local entry point requires the authorized `simplematch-local` cluster
and creates a new run-owned namespace with fresh business state. Unrelated
clusters, namespaces and PVs are not verification prerequisites. The protected
`simplematch-live` cluster is outside the automatic verification lifecycle.
For incremental work and compatible L2/L3 evidence,
follow the [Local lifecycle](../development/development-workflow.md#incremental-local-kubernetes-development).
Prepare the [persistent Local cluster](local-production-like-certification.md#persistent-local-cluster)
once. For a true fresh-cluster contract, the operator separately authorizes
native infrastructure creation before verification.

Select the focused Risk scenario explicitly:

```bash
./gradlew :tests:kubernetes:kubernetesTest
```

The selected Local FINAL Artifact must
match the explicitly chosen trading day and topology. A passing verification
requires real workload and applicable test completion. There is no separate
memory-measurement acceptance gate. This documented invocation is
a certification target, not a claim that the current source has passed live verification.

Local teardown deletes only the run-owned namespace and relies on native
storage reclamation. The Hosted runner delegates deletion of its own cluster to Kind.

The normal entry acquires AMD64 platform images and builds the selected
application/helper images with ordinary native caches. Backend Acceptance
uses the same image cache policy. Keep the fixed
`verification-local` tag and run serially; no lock is acquired. Do not
modify these tags outside the verifier during a run.

`buildKubernetesMatchingImage` and `:services:<service>:bootBuildKubernetesImage` build the required images after `manifestTest`. The run creates its immutable daily ConfigMap before
starting consumers. Native BootBuildImage and Docker tasks build
the application/helper images. The selected live test depends on its required
image tasks. Local image producers retain native task ordering to respect the
shared daemon capacity, without requiring unrelated image builds when one
image is selected. Both environments use BootBuildImage to produce original
CNB images under the final verification tag and share their layers in one
native Docker archive, imported one worker at a time. Hosted retains its
existing build ordering and same-job Docker and CNB cache reuse. The
fixture-publisher and Matching targets share the same native builder stage.
No cross-run image cache is configured. Actual selected workload readiness and
business execution qualify each environment's transport separately.
No build receipt or source attestation is maintained.
Backend Acceptance submits independent owner migrations together after
PostgreSQL bootstrap and starts Kafka topic provisioning as soon as Kafka is
ready. After the required Jobs, the fresh deployment checks empty business topics,
initializes the shared Matching group to explicit zero, and reads the complete
stable group positions before Open Barriers or writers start. Every Local broker
must report effective 90-day offset retention. Connect retains its immediate rollout
observation so the existing startup timeout is not extended. Nested Job
timings measure creation to terminal observation, including overlapping work;
they must not be added to the enclosing elapsed bootstrap phase.
Read the Matching image digest once for its session/Open Barrier
contract. Native Docker selects `linux/amd64` during export. Both environments
export the selected original CNB images in one archive to share common layers;
other tagged images retain individual archives. Digest-only references
retain exact node pulls. Kind imports one archive into one worker at a time
to bound memory. Actual readiness, Job completion and business
assertions establish execution, not per-worker probes or Pod image-ID checks.
The mandatory Hosted `:tests:kubernetes:kubernetesTest` entry point and failure propagation
remain unchanged, with advisory native host diagnostics.

Formal verification assumes exclusive, unchanged committed source and
approved delivery throughout the run. The operator records the Git revision;
the tests do not poll or compare Git state. Verification images are rebuilt
on every live invocation. Native image import, actual
workload readiness, Job completion and business assertions establish execution
without a separate worker or Pod image identity check.

## Native cleanup

Local verification deletes only the original run-owned Namespace with UID and
resourceVersion preconditions, then waits for namespace absence, including
after a failed assertion. Hosted verification calls native `kind delete cluster`
with the run-specific name, selected Docker context and private kubeconfig.
Other clusters are not creation prerequisites or cleanup targets.
If failed or interrupted creation leaves a cluster, the verifier reports it
for **manual inspection** without adopting it. Native command failure remains
a verification failure. There are no separate daemon, Node, volume or cluster
UID cleanup inventories. Unrelated resources and the canonical cluster are
not cleanup targets. Business fault-injection identities remain independent.

Connect registration uses REST inside an owned Ready Connect Pod. Its ingress policy permits
Connect peers on port 8083; the API Service Proxy originates on the control-plane node and is
not an authorized peer. The harness preserves that policy, checks any existing connector's
configuration, does not blindly repeat a POST, and requires the connector and
its tasks to reach `RUNNING` before admission. An initial POST exception
currently propagates before REST reconciliation, so ambiguous registration
completion is not proven recovered by this path. A namespace or service
rollout is not sufficient proof that the management path is reachable.

## Business assertion

After migrations, topic provisioning, fresh Matching offsets, native Open Barriers
and service readiness, the adapter
registers the Risk outbox connector and requires its connector/tasks to be `RUNNING`. It provisions
a fresh Account daily cash limit for the explicit trading day, then starts the verifier Job.

The verifier validates the mounted artifact and derives its content identity, selects an eligible instrument using
`RiskMatchingScenario`, and snapshots every selected-profile command-partition end offset
before submission. The Kafka observer defaults to `FIVE_PARTITIONS` and requires the selected
partition count on both Matching command and event topics (five in Local). This source-level
correction does not establish a successful deployed RM-1 run. The verifier then submits one
real BUY/LIMIT/ROD board-lot order through
`simplematch.risk.v2.OrderAdmissionService/SubmitNewOrder`. One timeout budget covers submission,
reconciliation and Kafka observation.

A synchronous acceptance requires validated accepted identities and route in the initial response.
Reconciliation permits an ambiguous gRPC `UNAVAILABLE` result only when the existing public
`GetAdmissionOutcome(command_id)` reaches durable `ACCEPTED`. The verifier never resubmits the order
or drives Risk recovery. `REJECTED`, `NOT_FOUND`, identity mismatch or deadline expiry fails.

Only records after the pre-submit offsets count. At-least-once duplicates are accepted only on the
same partition with byte-identical payloads; conflicting same-key records fail. Host Jupiter then
compares the durable admission journal, Risk outbox and delivered Kafka record: account/order/
command IDs, trading day, artifact hash, routing version and partition must agree, and outbox payload
bytes must exactly equal the Kafka bytes.

The local overlay explicitly disables Risk's CDC backpressure controller. This scenario directly
proves durable outbox delivery and does not insert synthetic CDC health. Production defaults and
the separately verified CDC lag safety controller retain their own scope; this acceptance does not
certify that controller.

## Evidence and failure handling

The Gradle/JUnit task result is the authoritative verification outcome, including required
business assertions, operational safety and cleanup. No run-level `summary.json`,
`ownership.json` or `preflight.json` is required. The verifier currently retains selected
run-owned business cross-check inputs and bounded failure diagnostics; these are not a
second PASS/FAIL gate.

The verifier emits one compact `rm1Observation` JSON record containing the run,
trading day, artifact and route, request command/order identities, and physical
Kafka payload bytes needed by the independent host assertions.
After native Job completion, the host requires exactly one such observation from
its single successful Pod and uses it directly for the outer assertions.
The typed verifier checks the decoded Kafka command directly. The partition end
offsets captured before submission remain the in-memory observation boundary,
not a separate receipt. Explicit seeks must reject an expired baseline rather
than reset to a later offset. The observer drains every partition to the
first-match frozen end offsets before accepting the command; an incomplete
range or elapsed observation deadline cannot produce a successful receipt.
The Kubernetes caller supplies its command boundary directly as a JSON argument
to the observer, without a remote file-transfer adapter.
The submission transport status and any terminal failure remain in the native Job log.
The in-Job typed verifier must validate actual admission acceptance. Outer Jupiter
assertions independently require the durable journal state `ACCEPTED` and exact
outbox/Kafka payload equality; teardown remains required.

The image runs the typed verifier directly. There is no file hand-off, side verdict
or collection acknowledgement. Native Job failure, absent/duplicate/malformed
business observations and failed durable assertions all fail the existing Jupiter test.
The Job deadline remains unchanged.

Native Job terminal conditions determine ordinary completion. Bounded logs
are collected on failure; a successful retry satisfies the canonical Job
policy without a second Pod/container success check. The Risk verifier still
requires the single successful Job-owned Pod and its business observation.
The verifier itself retains `backoffLimit: 0`. Native `kind delete cluster` is the only
cluster deletion actuator after successful creation. An uncertain partial creation
requires manual inspection rather than adopting or deleting a cluster on a name match.
Cleanup failures remain visible without replacing the original business/setup failure.

## Certification boundary

This Jupiter entry proves command-topic publication, not combined Kafka
Connect Pod replacement, stable offsets through restart and terminal
equivalent replay. An adapter fixture or a command-topic PASS cannot establish
aggregate five-owner, deployed Matching execution or Production acceptance.
Satisfy the [Local bootstrap prerequisites](local-production-like-certification.md#persistent-local-cluster) before execution.
