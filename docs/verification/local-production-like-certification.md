# Complete Local verification

This is the current repository-owned Local acceptance runbook. The single complete
entry point is `./gradlew --no-daemon verifyAll`. A successful focused test,
historical report, hosted CI job or manually operated environment is not a
complete-Local PASS. This workflow does not certify Staging or Production.

## Prerequisites and scope

Run against the current worktree, including tracked edits and untracked
inputs. No commit or stash is needed to start verification. Keep the tested
source stable throughout the run; existing source and image identity checks
remain mandatory. `verifyAllScope` rejects Gradle test exclusions or `--tests`
filters, non-`full-native-dev` Native selection, a non-`resting-buy` scenario,
Kubernetes retention/reuse, and unsupported Docker context or Shell inventory.
It requires an absolute, bootstrapped `VCPKG_ROOT`, `kind` on `PATH`, and a
working local Unix-socket Docker `default` context. See
[`gradle/complete-verification.gradle.kts`](../../gradle/complete-verification.gradle.kts)
for the executable prerequisite contract.

For Kafka-involving verification, preserve existing host JVM options while
enabling Native Memory Tracking:

```sh
export KAFKA_OPTS="${KAFKA_OPTS:-} -XX:NativeMemoryTracking=summary"
```

This host setting is not propagated to Pods. The Local memory gate requires
run-owned cgroup limits, current/peak/OOM readings, process RSS and consistent
resource-limit evidence. It does not require NMT or `jcmd` inside Kafka/Connect
verification containers.

The messaging-enabled Native CTest suite requires a **separately created,
disposable Kafka broker** and a private single-partition topic. Provision and
check the fixture according to [Native verification](native-verification.md#isolated-kafka-broker-tests),
then export the actual isolated endpoint and topic:

```sh
export SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS="REPLACE_WITH_ISOLATED_LOOPBACK_BOOTSTRAP"
export SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC="REPLACE_WITH_RUN_OWNED_TOPIC"
```

These placeholders must be replaced with the verified fixture before running
any tests; do not use them literally. Never use the shared/canonical Kafka
cluster. Gradle/CTest does **not** create this fixture: missing values cause
skipped broker tests, and `nativeTest`
rejects skipped results. Keep the fixture alive through the test, then verify
its exact identity and clean up only resources owned by that run.

## Execute and accept

```sh
./gradlew --no-daemon verifyAllScope
./gradlew --no-daemon verifyAll
```

`verifyAll` selects the existing Java owner tests, `staticAnalysis`,
`manifestCheck`, Native CMake/CTest, Flyway and dependency integration,
QuickFIX certification, plus the `resting-buy` disposable Kubernetes scenario.
The source-selected task matrix is in
[`gradle/complete-verification.gradle.kts`](../../gradle/complete-verification.gradle.kts).
It includes the still-required Market Data Streamer and Query Redis security
tests, even when those services are not used by the selected Local deployment.
They cannot be skipped merely because a new runtime topology is preferred.

Required JUnit owners must execute nonempty, unskipped tests. The Kubernetes
safety classes must actually run; all domain, source, manifest, static-analysis,
native and cleanup failures propagate through native Gradle/JUnit/CTest task
results. There is no second JSON PASS/FAIL authority.

Local Kubernetes verification creates a new run-owned disposable kind cluster,
uses a fresh evidence directory, binds images to the source and Docker daemon,
and enforces exact identity and teardown checks. It does not adopt a previous
cluster, retain nodes as a PASS, touch the canonical cluster or use a
manually-managed development cluster as its certification target.

Only report **complete Local PASS for the tested source** after
`verifyAll` succeeds, all mandatory assertions execute, and cleanup is
confirmed. A WIP run is evidence for that worktree, not proof of the
committed HEAD or a final commit-specific certification. If the source,
image identity, runtime or evidence changes, restart
verification rather than combining partial runs. Preserve failed-run details
and any ownership uncertainty; never infer successful cleanup from missing
diagnostics.

## Current blocking dependency

The `resting-buy` profile includes Unified Market Data. Its deployment
preflight currently fails closed in
[`RiskCommandDeployment.requireSourceIdentityAndCredentials`](../../tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/RiskCommandDeployment.java)
until **#285** provides dedicated PostgreSQL runtime/migrator identities,
mTLS and pinned source generation. The separate database-bootstrap check also
rejects legacy runtime-role/privileged Flyway wiring. This is an implementation
gap, not an operator flag or a waiver to bypass. Consequently a passing Native,
Java, manifest or static-analysis slice cannot establish complete Local PASS
until the source and deployment contract are repaired and the whole gate reruns.

The Unified image, fresh `unified_market_data` SQL assertions, and physical
source oracle's persisted `source_provenance_sha256` comparison have focused
source/test corrections. The oracle also checks zero-offset checkpoints for
all five fresh V1 partitions. However, the selected Kubernetes scenario still
uses a legacy plaintext observer: the new mTLS observer requires run-owned
client credentials and server trust material that #285 must provision and
wire into the scenario. Full Local acceptance still requires those changes
and execution of the mandatory deployed scenario.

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
