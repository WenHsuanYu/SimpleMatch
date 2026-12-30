# Native verification through Gradle

Run `cmake --preset dev && cmake --build --preset dev && ctest --preset dev` from the repository root.
The task configures and builds `dev`, then executes the existing CTest suite.
Install the normal CMake, Ninja, compiler, and vcpkg prerequisites first.
Set `VCPKG_ROOT` to the existing vcpkg installation.
This task does not install host tools. The messaging-enabled full preset uses
CTest-owned disposable Docker fixtures; the ordinary core presets and the focused
`ci-messaging` preset do not select those fixtures.

CMake and CTest remain the native build and assertion owners.
Gradle calls them directly without a Shell launcher or a Java copy of their tests.
Normal dependency and compilation caches remain available.
CTest executes the selected tests on every invocation. Gradle calls CTest
with its native no-tests and failure handling and retains the JUnit XML.
The ordinary presets exclude the approved Local artifact label; `ci-messaging`
also excludes the existing `kafka-integration` label. The full preset selects
all required tests. Selected fixture tests fail directly
when their necessary inputs are absent.

| Property | Meaning |
| --- | --- |
| `nativePreset` | `dev` by default. Also accepts `ci-messaging`, `ci-fast`, `ci-messaging`, and `ci-sanitize`. |
| `nativeParallelism` | Build and test parallelism from 1 through 8. The default is 2. |
| `nativeEvidence` | New evidence directory. The default is `out/verification/native/<UUID>`. Existing paths fail before configuration. |

To reproduce the Hosted Native Runtime scope, use
`cmake --preset ci-messaging && cmake --build --preset ci-messaging && ctest --preset ci-messaging`. It compiles and links the
production executable, exercises the existing service-independent Core,
Messaging adapter, telemetry, startup and liveness tests, and does
not certify live Broker integration.

Matching liveness measures the age of the owner's original
`updated_at_boottime_ms` sample using Linux CLOCK_BOOTTIME in the same
container, including elapsed suspend time. Missing, nonpositive, future or
older-than-30-second samples fail closed; a terminal status also fails.
The separate `updated_at_epoch_ms` field remains the wall-clock sample for
Gateway freshness and telemetry, not the local liveness age.

For the full messaging-enabled native suite, use:

```bash
cmake --preset ci-messaging && cmake --build --preset ci-messaging --parallel 2 && ctest --preset ci-messaging
```

Each run writes `ctest.xml` with named test results in its new evidence directory.
Configure, build, and test commands have separate bounded process deadlines.
Their failures propagate through Gradle.
An interrupted invocation provides no PASS and requires a new evidence path.

The CTest capacity benchmark checks native command/event integrity and deterministic
replay. The runtime-driver suite also includes bounded 10,000-command local-day replay.
These core-only tests do not prove Kafka delivery, Kubernetes recovery,
a wall-clock soak or production capacity. The broker-backed tests below
separately verify bounded Kafka producer/consumer and offset behavior.

## Isolated Kafka Broker tests

The messaging-enabled CTest suite includes nine tests that require a real Kafka Broker.
CTest's `FIXTURES_SETUP`, `FIXTURES_REQUIRED` and `FIXTURES_CLEANUP` schedule
the shared fixture lifecycle. Do not connect these tests to a shared or canonical Kafka installation.

`RdkafkaCppApiBrokerTest.PreservesBinaryRecordAndCommittedOffsetAcrossAdapters`
seeds Kafka using a test-only native producer, independently of Matching
publication. It checks the production direct consumer's binary key/value
integrity, partition assignment, polling, seeking, committed next-offset
observation and retained replay. The independent group-commit control
does not represent a Matching publication mode.

`RdkafkaCppApiBrokerTest.RejectsPendingTransactionalOffsetAndRecoversFromCommittedNext`
creates a new Consumer Group and a new `transactional.id` for each run.
It publishes two input records. Let `B` be the initial log end offset.
The test commits `K1 = B + 1` in a Kafka transaction.
It then stages `K2 = B + 2` in a second, open transaction.
The Native consumer must not return a recovery offset while `K2` is pending.
The test checks a separate control Group to limit false failures from Broker-wide outages.
After the transaction commits, the consumer must return `K2`.
It must also read the retained record and resume without replaying the committed prefix.

`RdkafkaCppApiBrokerTest.CommitsCompleteOutputsAndFencesUnresolvedPredecessor`
checks atomic zero/one/multiple event publication and source next-offset commit,
abort, stale producer fencing, physical versus read-committed event history,
and recovery from a client commit timeout with an unknown result.
`RdkafkaCppApiBrokerTest.ResolvesTransactionAfterNativePredecessorSigkill`
uses a separate Native process killed after staging output and source offset;
the successor resolves the transaction using the same transactional identity
and verifies the committed boundary and read-committed output.

The two `RdkafkaCppApiBrokerTest.AtomicPublisher*` tests exercise the atomic
adapter directly: guarded same-ID initialization resolves the
predecessor, and complete 0/1/1,025-output commands commit their source next-offset
with exact ordered bytes. They also deny invalid lifecycle reuse, a fenced old
producer and local offset regression. The production Matching Driver now uses this
adapter; its command-level integration and negative controls are separately exercised
by `MatchingPartitionRuntimeDriverTest.Atomic*` and `PartitionReplayCoordinatorTest.Atomic*`.
`RdkafkaDriverBrokerTest.AtomicRuntimeCommitsCompleteCommandsOnRealBroker`
exercises the actual Native Driver, source consumer and transactional publisher
with a fresh five-partition `matching.commands`/`matching.events` pair.
It verifies broker committed-next for zero/one/multiple outputs and a duplicate,
stops the first Driver, and starts a replacement using the same transactional
identity. The replacement replays the committed prefix without republishing
effects. This is not a deployed SIGKILL-to-READY/FIX or downstream convergence
certification.

Use the full preset for a dedicated integration run. A focused CTest selection
also inserts the required setup and cleanup automatically:

```sh
ctest --preset ci-messaging --output-on-failure -L kafka-integration
```

Setup creates a uniquely named `apache/kafka:4.4.0` Broker on the local Docker
default context, publishes a loopback port and creates two private five-partition
smoke topics plus the five-partition `matching.commands` and `matching.events`
journals. It checks fresh offsets and Broker readiness through Kafka's own CLI.
All Native broker witnesses require only this broker.
The private test directory conveys the
fixture values to the existing test executables; no environment exports are
needed. Direct executable diagnostics retain the previous explicit environment
interface, but are not complete CTest acceptance. Missing inputs fail closed.

For a focused non-integration run in an already built full Native directory,
use CTest's `-LE 'approved-local-artifact|kafka-integration'` selector.
This is not full Native acceptance. The full preset selects the three
`ApprovedLocalArtifactTest` cases, which require the actual approved delivery.

The Driver test intentionally uses the production topic names and requires
an empty command journal at physical offset zero; **never** point its bootstrap
address at a canonical or shared Kafka cluster. Only after confirming run-owned
Broker identity and empty source and event journals does setup supply
`SIMPLEMATCH_NATIVE_DRIVER_ISOLATED=1` authorization.
The Driver test commits four command offsets; every CTest invocation must use
a new Broker rather than resetting source offsets.

CTest cleanup removes the exact Broker ID after checking the original Docker
daemon identity. Setup refuses a pre-existing fixture
directory. If interrupted or cleanup fails, inspect the recorded identities in
`out/build/ci-messaging/native-broker-fixture` and clean only confirmed
run-owned resources before a new invocation. Do not discard that directory
while ownership or cleanup is unresolved. Never use CTest fixture exclusion
flags or concurrent invocations for formal acceptance.
CTest serializes both `RdkafkaCppApiBrokerTest` and `RdkafkaDriverBrokerTest`
under one `RESOURCE_LOCK`. Their topic pairs are distinct, but both use the
same disposable Broker and its transaction coordinator. Other CTest cases
remain parallelizable.
These tests cover one isolated Broker. They do not certify multi-Broker failover,
Consumer Group generation fencing, arbitrary delayed wire requests,
visibility-aware downstream history consumption, or a Kubernetes-triggered
Matching Driver restart.

## Optional 400-book saturation check

The regular CTest capacity benchmark immediately cancels each resting order. It verifies
command processing and replay, but it does not fill both sides of every order book.

Use this separate target to check the complete local Matching Core envelope:

```bash
cmake --preset ci-messaging
cmake --build --preset ci-messaging --target simplematch_matching_capacity_envelope_test --parallel 2
out/build/ci-messaging/simplematch_matching_capacity_envelope_test --gtest_filter='MatchingCapacityEnvelopeTest.*'
```

The CMake configuration excludes this executable from `ALL` and CTest. Its 400-book scenario accepts one Core Open Barrier and 819,200 non-crossing orders.
Each book holds 1,024 buy orders and 1,024 sell orders. The test rejects 800 additional orders,
one per side per book, without changing order counts. It requires zero unintended trades.

Two separate Core instances process the same deterministic command sequence. The test compares
accepted-command semantics, rolling digests of serialized event keys and values, and final state
checksums. It also rejects duplicate output keys. It keeps the event keys but not the serialized
value payloads. A Linux run reports the test process's peak RSS. That value is **not** the
Matching Pod's memory use.

This is a deterministic Core and event-encoding test, not a deployed-service test. An
over-capacity Core rejection causes the deployed coordinator to fail closed.
The test does not prove non-disruptive live refusal.

## Optional high-capacity Core workload

The same opt-in executable has a smaller high-capacity sequence. It fills one instrument with
1,024 orders on each side, cancels all 2,048 orders, and fills both sides again. It requires
6,145 accepted Core commands including Open Barrier. It checks the per-phase order count,
event semantics, serialized key/value digests, and final deterministic Core state. Run:

```bash
out/build/ci-messaging/simplematch_matching_capacity_envelope_test \
  --gtest_filter='MatchingCapacityEnvelopeTest.RefillsOneBookAfter1024PerSideCancellation'
```

The 400-instrument staged sequence is `DISABLED_Staged400Books1024PerSide`.
It requires both an exact GoogleTest filter with `--gtest_also_run_disabled_tests` and the
`SIMPLEMATCH_HIGH_ENVELOPE_APPROVAL=RUN_2457600_CORE_COMMANDS` environment value. It will not
run from ordinary CTest or the default opt-in test filter. Before running this expensive test,
check current CPU and memory headroom and apply external resource and elapsed-time bounds.

The Core-only run exceeds the Local daily distinct-command limit and is not a
deployment acceptance workload.

The Core capacity workload above, Runtime/Coordinator backpressure and replay contracts,
and actual deployed five-owner capacity/recovery requirements remain independent of memory measurement.
