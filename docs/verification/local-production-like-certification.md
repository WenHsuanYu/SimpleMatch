# Complete Local verification

This is the current repository-owned Local acceptance runbook. The single complete
entry point is `./gradlew --no-daemon verifyAll`. A successful focused test,
historical report, hosted CI job or manually operated environment is not a
complete-Local PASS. This workflow does not certify Staging or Production.

## Prerequisites and scope

Run formal verification from a clean, committed worktree. The operator
records its Git revision and keeps source and approved inputs unchanged.
Do not use task exclusions or test filters for complete acceptance.
Use the `full-native-dev` preset, `resting-buy` scenario, disposable Kind,
and Native Docker `default` context. Set up the native toolchains normally;
their actual build and execution failures propagate directly. Focused tests
may run on candidate source. No separate source or toolchain attestation
is required. The approved artifact SHA and Matching session digest remain
mandatory business inputs.

The owner decision of 2026-12-09 retires mandatory memory measurements,
including cgroup/RSS/OOM history, static memory estimates and JVM diagnostics.
Required workloads and business/recovery tests must still complete normally.
Kubernetes resource declarations remain deployment configuration, not a
separate evidence gate. The subsequent #326 owner decision also retires
the opt-in Native memory-measurement test target and redundant Hosted
source and build-receipt checks.

The messaging-enabled Native CTest suite requires a **separately created,
disposable Kafka broker** and two private single-partition topics. Provision and
check the fixture according to [Native verification](native-verification.md#isolated-kafka-broker-tests),
then export the actual isolated endpoint and distinct command/event topics:

```sh
export SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS="REPLACE_WITH_ISOLATED_LOOPBACK_BOOTSTRAP"
export SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC="REPLACE_WITH_RUN_OWNED_TOPIC"
export SIMPLEMATCH_KAFKA_CPP_API_SMOKE_EVENTS_TOPIC="REPLACE_WITH_RUN_OWNED_EVENTS_TOPIC"
```

These placeholders must be replaced with the verified fixture before running
any tests; do not use them literally. Never use the shared/canonical Kafka
cluster. Gradle/CTest does **not** create this fixture. Full Native includes
the real Broker/Lease integration and approved artifact tests; selected
tests fail if their necessary inputs are absent. Follow the Native runbook
for the additional fresh five-partition pair and isolated Lease API fixture.
Keep these fixtures alive through the test and clean up only run-owned resources.

## Execute and accept

```sh
./gradlew --no-daemon verifyAll
```

`verifyAll` selects the existing Java owner tests, `staticAnalysis`,
`manifestCheck`, Native CMake/CTest, Flyway and dependency integration,
QuickFIX certification, plus the `resting-buy` disposable Kubernetes scenario.
The native dependency graph in
[`gradle/complete-verification.gradle.kts`](../../gradle/complete-verification.gradle.kts)
also selects Risk's approved Local artifact tests. Retired Market Data
Streamer/Projection coverage must not be restored as an acceptance dependency.
Gradle/JUnit/CTest own selection, caching and failure propagation.
Missing required behavior, filtered-out suites, or incomplete cleanup do not
qualify for complete acceptance. There is no second result monitor or JSON verdict.

Local Kubernetes verification creates a new run-owned disposable kind cluster,
uses a fresh evidence directory and builds the selected images in that
invocation, and delegates teardown to `kind delete cluster` with the run-specific name and
private kubeconfig. It does not adopt a previous
cluster, retain nodes as a PASS, touch the canonical cluster or use a
manually-managed development cluster as its certification target.

Local image builds and platform-image pulls select `linux/amd64`; the build
uses native no-cache options for image layers and CNB build caches; existing
dependency-download caches remain. Docker and
kind own image export and import. The ordinary Kubernetes `IfNotPresent` policy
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
`verifyAll` succeeds, all mandatory assertions execute, and cleanup is
confirmed. A WIP run is evidence for that worktree, not proof of the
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

For every completed or failed Gate, post a **redacted, self-contained receipt**
directly to its owning GitHub Issue: source and image identity, exact command,
run-owned resource identity, assertions executed, counts, PASS/FAIL/UNVERIFIED,
failure cause or uncertainty, and the native cleanup result.
Keep raw diagnostics only while investigating; after the Issue receipt
is confirmed, remove the run-owned `out/` artifacts, including generated builds
and cached evidence. Do not preserve a second local copy, archive, or
`out/records` bundle. Record a failure before clearing its diagnostic state;
retain evidence temporarily if the cause is still being investigated. Removing
build output trades disk space for a later rebuild and cannot be interpreted as
test success or cleanup of Docker/Kubernetes resources.

### One fresh cluster for the final Local Gates

Plan #285 fresh bootstrap, #267 five-owner stress, #268 controlled replacement,
SIGKILL and public FIX/downstream convergence, then #269 unfiltered `verifyAll`
as **one** unchanged-source/image campaign with **one newly created run-owned kind
cluster**. Reuse its nodes across Gates; verify each Gate's own fresh starting
state through exact topic IDs/offsets, PostgreSQL/Flyway, PVC/Pod UIDs, routing,
Open Barrier and image fingerprints. Reset only individually owned, isolated
scenario resources. If a Gate changes non-isolatable authoritative state, or
source/image identity changes, stop and report that its required fresh state is
unproven; do not label a dirty rerun Fresh.

The disposable `verifyKubernetes` owner creates and tears down its own cluster.
The mandatory `RestingBuyKubernetesTest` now wires the Fresh bootstrap, approved
five-owner bounded FIX load and later recovery/UMD/business assertions to one
owned lifecycle. **This source path has not yet passed formal live verification.**
Do not count separate cluster runs as a successful shared campaign or suppress
the Kubernetes portion of `verifyAll`. Preserve failure diagnostics before
exact run-owned teardown, publish independent Gate receipts to the Issues, and
remove temporary `out/` outputs after confirming the receipts.

## Matching-specific requirements and current status

The single maintained [Matching Local safety, functionality and verification plan](../plans/matching-local-safety-and-verification.md)
defines the current ownership, Kafka, replay, ordinary replacement, hard-crash
recovery and future promotion boundary. This runbook owns **how** the required
Local tasks run; it does not maintain a second Matching acceptance policy.
Normal replacement positive evidence does not turn a failed later SIGKILL
recovery assertion into a passing JUnit task. The source-aligned `verifyAll`
remains mandatory, and optional transactional research is not silently added
to or substituted for it.

The `resting-buy` profile includes Unified Market Data. Historical #285
preflight failures involved privileged Flyway credentials, obsolete Risk
runtime-password bootstrap, and observer identity/mTLS wiring; those findings
must be evaluated against the **current source and fresh deployment**, rather
than assumed to remain the latest blocker.

The 2026-12-05 disposable `resting-buy` run (see
[Issue #268](https://github.com/WenHsuanYu/SimpleMatch/issues/268))
passed PostgreSQL Flyway startup and produced a physical
`MATCHING_EVENT_TYPE_ORDER_RESTED` on `matching.events` partition 4. It
then **failed** during replacement of `matching-4`: the new Pod did not
become Ready before the recovery budget and its startup probe restarted the
container. A still-held Kubernetes Lease is a strong source-level hypothesis,
not a confirmed Kafka upstream error. This is an actual **current deployed
recovery FAIL**, not a certified fresh Local startup or `verifyAll` PASS.
The current source's run-owned Lease/runtime diagnostics and an independently
reviewed repair or justified, separately scoped availability limitation are
necessary before claiming deployed recovery.

### 2026-12-06 disposable Local restart evidence

Source `705d97a1b0ef91a92cc329f6f54a63e56e3ddab8`, documented in
[Issue #268](https://github.com/WenHsuanYu/SimpleMatch/issues/268),
isolated kind `simplematch-s3-c97e0cba-46e`, matching image
`simplematch-matching:local-aa0c1928-18c`. The unfiltered
`verifyKubernetes -PkubernetesScenario=resting-buy
-PkubernetesMode=disposable -PkubernetesDockerContext=default` exited
**FAILED** (JUnit 1/1 failed, none skipped). This is a focused Kubernetes
result, **not** an unfiltered `verifyAll` attempt.

The actual PostgreSQL bootstrap, all six service Flyway Jobs, Publication
installation/readiness, Kafka topic provisioning and five-partition Open
Barrier Job were `Complete`. The deployed Kafka (3/3), Matching (5/5),
PostgreSQL (1/1), dual Kafka Connect workers and all selected Java/FIX
workloads became Ready. A real public FIX BUY yielded a durable
`MATCHING_EVENT_TYPE_ORDER_RESTED` in `matching.events` partition 4;
QuickFIX Pod replacement and FIX client reconnect/resend also completed.
These facts establish a successful fresh-startup prefix only.

The test then deleted `matching-4` to verify replay on a replacement Pod.
The new Pod UID differed, but the Lease still named its previous holder.
The new Pod remained `1/2 Ready`, its Matching container was restarted by
the startup probe, and runtime status was `NOT_READY`. JUnit reported
`Matching business recovery exceeded three minutes` in
`KubernetesMatchingRecovery.replaceOwner`. Code inspection found that the
initial held-Lease acquisition policy cannot transition without a certified
monotonic observation margin; the Local manifests do not supply one. That
explains the observed safe refusal, but does not by itself establish an
externally certified automatic takeover protocol or a Kafka Broker defect.
Do not erase the Lease, bypass ownership, or increase the probe timeout to
turn this failure into a PASS.

The run captured Pod/events/runtime diagnostics and source/image identities,
then deleted its owned cluster; `kind get clusters` reported no remaining
clusters. **#285 startup: demonstrated; deployed missing-critical-dependency
denial: not yet verified. #268 / #286 owner-replacement recovery: FAIL.**
Gate #267 stress and unfiltered `verifyAll` were not run here. Leave their
separate ACs OPEN until directly proven.

### 2026-12-06 deployed missing-Risk-credential denial

The disposable `risk-command` run (see
[Issue #285](https://github.com/WenHsuanYu/SimpleMatch/issues/285))
completed `verifyKubernetes` successfully (56 tasks, JUnit 1/1 non-skipped).
After the authenticated business scenario, the test removed only its run-owned
`risk-service-secrets` and deleted the original Risk Pod. The replacement Pod
had a distinct UID and remained not Ready with
`CreateContainerConfigError`; the Deployment reported zero available replicas.
The run observed the Pod UIDs, waiting reason and availability, then
cleaned up its disposable kind cluster.
`kind get clusters` confirmed no remaining clusters after the run.

This is positive evidence for #285's **deployed missing-critical-dependency
fail-closed** contract, not a Matching owner-takeover PASS. The separate
`resting-buy` owner replacement and unfiltered `verifyAll` remain failed or
unverified as documented above. The source contained the tested uncommitted
Risk denial helper; the code was subsequently committed as `bbc33510`.

## Focused verification (not a substitute)

| Scope | Entry point |
| --- | --- |
| Native CMake/CTest | `./gradlew nativeTest -PnativePreset=full-native-dev` with isolated Kafka fixture |
| CDC publication and transport faults | `./gradlew verifyCdc` |
| PostgreSQL/Flyway integration | `./gradlew verifyPostgres` |
| Java quality and manifest contracts | `./gradlew staticAnalysis manifestCheck` |
| Selected run-owned Kubernetes scenario | `./gradlew verifyKubernetes` |
| Optional Unified outage/critical FIX continuity | `./gradlew verifyKubernetesUnifiedFocused` |

Read [deployment preflight](../development/development-workflow.md#deployment-tests)
before any cluster, fault injection or cleanup. The focused Unified scenario
requires an actual nonempty, unskipped JUnit run and remains distinct from
full `verifyAll`. Runtime deployment failures are not remedied by lowering
requirements or replacing behavioral tests with manifest checks.

## Verification boundaries and reference material

The Local acceptance contract does not establish external HA, 15-owner
Staging/Production behavior, production latency, sustained capacity or a
production FIX counterparty. The selected topology is described in
[ADR-0018](../adr/0018-single-five-owner-topology-and-unified-market-data.md);
source and runtime consistency requirements are described in
[ADR-0020](../adr/0020-native-verification-gates-not-custom-verdicts.md).

The former external promotion sequence, historical runs and retired runner
instructions are preserved only in
[the archived runbook](archive/local-production-like-certification-legacy.md).
Its commands and historical PASS records are **not current operating instructions**.
