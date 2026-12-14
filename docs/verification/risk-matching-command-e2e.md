# RM-1 Risk-to-Matching deployed E2E verification

`./gradlew verifyKubernetes` is designed to build current images and use
Jupiter to prove one fresh BUY command
crosses the durable Risk admission/outbox boundary, Debezium, and `matching.commands`. The host
adapter creates real kind nodes in the selected Docker engine and deploys real PostgreSQL, Kafka,
Account, Risk, Connect and verifier workloads. This is local deployed evidence; its scope ends at
the command topic. Matching execution and aggregate `full-local` certification
have separate scope and entry points; this command-topic check establishes no HA proof.
The current command-topic verifier selects the five-partition
`LOCAL_5_400` topology. This removes the retired probe/profile mismatch,
but it is not evidence that the deployed RM-1 scenario has passed.

## Ownership and design

`tools/kubernetes-tests` owns image preparation, cluster and namespace lifecycle,
fixture provisioning, bounded diagnostics, evidence collection and cross-layer Jupiter assertions.
The existing `tools/risk-matching-e2e-verifier` owns typed Market Reference validation, scenario
selection, gRPC submission/reconciliation, Kafka observation, protobuf decoding and semantic checks.
The host reuses that verifier rather than duplicating its protocol assertions.

`deploy/k8s/verification/risk-matching-e2e-verifier-job.yaml` owns the verifier's execution policy,
security, resource limits, mounts and CLI arguments. `matching-open-barrier-job.yaml` invokes the
native fixture publisher before Risk starts. Run ConfigMaps are immutable and contain only test
inputs. Versioned Account/Risk Flyway migrations and the Risk outbox connector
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
evidence destinations, same-name clusters and invalid topology. The Matching
digest is a session input. It never adopts an older namespace or resumes an interrupted verdict.

## Preconditions and local verification

Run from the repository root with the project's Java/Gradle toolchain, Docker, kind, kubectl, Bash,
Ruby, jq, GNU tar and timeout available. The command does not install software or acquire credentials.
Image builds and initial platform-image pulls need their normal dependency network access.

Use the Native Docker `default` context with a local Unix socket. The
harness uses its own private kubeconfig, so the current `kubectl` context
does not select the deployment target. Bind native Docker and Kind commands
to the selected context without changing the workstation default.

The verifier uses a private per-run kubeconfig under
`/tmp/simplematch-kubernetes-coordination`. It does not write ownership receipts or adopt
existing clusters. If ownership cannot be proven after interrupted creation, cleanup fails closed
and the operator must inspect the exact disposable resources manually.
Native Docker does not require Docker Desktop file sharing.

The verifier checks the selected topology and approved artifact; native tools
report actual execution failures. The owner decision of 2026-12-09 retires static memory budgets and
mandatory cgroup/RSS/OOM or JVM observations. The scenario still requires actual
scheduling, startup, business completion and native cleanup. Requests and
limits remain ordinary Kubernetes deployment configuration.

Run the offline suite and static analysis before a deployment:

```bash
./gradlew :tools:kubernetes-tests:check staticAnalysis --no-daemon
./gradlew manifestCheck
```

The ordinary `test` task excludes the `kubernetes-live` tag. Its process, filesystem and real
kubectl/API-fixture tests validate adapter behavior; only `verifyKubernetes` executes the deployed
business scenario.

## Run with a disposable cluster

Use Docker Context `default` (Native Docker Engine) for kind clusters and image builds.
The verifier selects this context automatically; prepare the environment once rather than
passing per-run `-P` options.
The Kubernetes context `kind-simplematch-live` is separate from the Docker context.
Verify that all kind node `/var` filesystems are disk-backed and not tmpfs.

Every invocation uses a new disposable four-node kind cluster with a unique run-derived
name and isolated namespace. Existing clusters are never adopted. The manually managed
`simplematch-live` cluster is outside the automatic verification lifecycle.

Run without custom Gradle properties:

```bash
./gradlew verifyKubernetes
```

The selected Local FINAL Artifact must
match the explicitly chosen trading day and topology. A passing verification
requires real workload and applicable test completion. There is no separate
memory-measurement acceptance gate. This documented invocation is
a certification target, not a claim that the current source has passed live verification.

**Current RM-1 Local status:** the Java verifier, Kafka observation and Native
Open Barrier fixture now require five partitions. This removes the known
source-level fifteen-partition mismatch. The Local invocation above still
needs actual run-owned startup, source and Kafka evidence; do not claim an
RM-1 PASS without that execution.

Normal teardown delegates the run-specific cluster deletion to Kind.
Disposable mode isolates node-level faults from any shared cluster.

The normal entry acquires AMD64 platform images and rebuilds the selected
application/helper images without build cache. Keep the fixed
`verification-local` tag and run serially; no lock is acquired. Do not
modify these tags outside the verifier during a run.

`prepareKubernetesImageInputs` builds the approved artifact image and pulls
the platform prerequisites. Native BootBuildImage and Docker tasks build
the application/helper images. Both live test tasks depend on the complete
build chain. No build receipt or source attestation is maintained.
Read the Matching image digest once for its session/Open Barrier
contract. Native Docker selects `linux/amd64` during export; kind imports
sequentially to bound memory. Actual readiness, Job completion and business
assertions establish execution, not per-worker probes or Pod image-ID checks.
The mandatory Hosted `verifyKubernetes` entry point and failure propagation
remain unchanged, with advisory native host diagnostics.

Formal verification assumes exclusive, unchanged committed source and
approved delivery throughout the run. The operator records the Git revision;
the tests do not poll or compare Git state. Verification images are rebuilt
on every live invocation. Native image import, actual
workload readiness, Job completion and business assertions establish execution
without a separate worker or Pod image identity check.

## Native cleanup

After successful creation, the verifier calls native `kind delete cluster`
with the run-specific name, selected Docker context and private kubeconfig,
including after a failed assertion. It rejects an existing same-name cluster.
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

After migrations, topic provisioning, native Open Barriers and service readiness, the adapter
registers the Risk outbox connector and requires its connector/tasks to be `RUNNING`. It provisions
a fresh Account daily cash limit for the explicit trading day, then starts the verifier Job.

The verifier validates the mounted artifact and checksum, selects an eligible instrument using
`RiskMatchingScenario`, and snapshots every selected-profile command-partition end offset
before submission. The Kafka observer defaults to `LOCAL_5_400` and requires exactly five
partitions (`0` through `4`) on the Matching command and event topics. This source-level
correction does not establish a successful deployed RM-1 run. The verifier then submits one
real BUY/LIMIT/ROD board-lot order through
`simplematch.risk.v2.OrderAdmissionService/SubmitNewOrder`. One timeout budget covers submission,
reconciliation and Kafka observation.

`SYNCHRONOUS_ACCEPTED` means the initial response contains validated accepted identities and route.
`RECOVERED_ACCEPTED` permits an ambiguous gRPC `UNAVAILABLE` result only when the existing public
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

The verifier emits one compact `rm1Observation` JSON record containing selected
instrument, request, terminal admission outcome and the physical Kafka record.
After native Job completion, the host requires exactly one such observation from
its single successful Pod and retains it in `verifier/observation.json`. The original
Kafka payload is retained in the record evidence; the typed verifier checks its decoded
command directly. The partition end
offsets captured before submission remain the in-memory observation boundary,
not a separate receipt. Explicit seeks must reject an expired baseline rather
than reset to a later offset. The observer drains every partition to the
first-match frozen end offsets before accepting the command; an incomplete
range or elapsed observation deadline cannot produce a successful receipt.
The Kubernetes caller supplies its command boundary directly as a JSON argument
to the observer, without a remote file-transfer adapter.
The submission transport status and any terminal failure remain in the native Job log.
The existing in-Job typed verifier must pass its own domain checks, and its normalized
outcome must be terminal `ACCEPTED`; outer Jupiter assertions and teardown remain required.

The image runs the typed verifier directly. There is no file hand-off, side verdict
or collection acknowledgement. Native Job failure, absent/duplicate/malformed
business observations and failed durable assertions all fail the existing Jupiter test.
The Job deadline remains unchanged.

Before deletion, diagnostics preserve bounded inventory, events, owned Job/Pod termination state
and available logs, including failed attempts of retryable migration Jobs. A successful retry
satisfies the canonical Job policy; an earlier failed attempt remains visible in the evidence.
The verifier itself retains `backoffLimit: 0`. Native `kind delete cluster` is the only
cluster deletion actuator after successful creation. An uncertain partial creation
requires manual inspection rather than adopting or deleting a cluster on a name match.
Cleanup failures remain visible without replacing the original business/setup failure.

## Certification boundary

This Jupiter entry proves command-topic publication, not combined Kafka
Connect Pod replacement, stable offsets through restart and terminal
equivalent replay. An adapter fixture or a command-topic PASS cannot establish
aggregate five-owner, deployed Matching execution or Production acceptance.
The source-selected test also remains subject to the Local PostgreSQL
bootstrap prerequisites in [#285](local-production-like-certification.md#current-blocking-dependency);
without satisfying that preflight, an executable entry is not a deployed PASS.
