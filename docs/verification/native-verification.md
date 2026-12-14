# Native verification through Gradle

Run `./gradlew nativeTest` from the repository root.
The task configures and builds `dev-debug`, then executes the existing CTest suite.
Install the normal CMake, Ninja, compiler, and vcpkg prerequisites first.
Set `VCPKG_ROOT` to the existing vcpkg installation.
This task does not install host tools or start Docker resources.

CMake and CTest remain the native build and assertion owners.
Gradle calls them directly without a Shell launcher or a Java copy of their tests.
Normal dependency and compilation caches remain available.
CTest executes its discovered tests on every invocation. Gradle `nativeTest`
rejects empty, failed, skipped or disabled CTest results from the generated
JUnit XML; CTest alone does not reject every skipped GoogleTest.

| Property | Meaning |
| --- | --- |
| `nativePreset` | `dev-debug` by default. Also accepts `full-native-dev`, `ci-fast`, and `ci-sanitize`. |
| `nativeParallelism` | Build and test parallelism from 1 through 8. The default is 2. |
| `nativeEvidence` | New evidence directory. The default is `out/verification/native/<UUID>`. Existing paths fail before configuration. |

For the messaging-enabled native suite, use:

```bash
./gradlew nativeTest -PnativePreset=full-native-dev -PnativeParallelism=2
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

The messaging-enabled CTest suite includes seven tests that require a real Kafka Broker.
None starts a Broker. Do not connect these tests to a shared or canonical Kafka installation.

`RdkafkaCppApiBrokerTest.PreservesBinaryRecordAndCommittedOffsetAcrossAdapters`
checks the Native C++ producer and consumer against Kafka. It checks binary
key/value integrity, partition assignment, polling, seeking, synchronous
next-offset commit, and retained replay.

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
exercises the actual Native Driver, source consumer, transactional publisher and
Kubernetes Lease adapter in one component scenario. It requires both a fresh
five-partition `matching.commands`/`matching.events` pair and an initially
unheld Lease in an isolated Kubernetes API fixture. It verifies broker
committed-next for zero/one/multiple outputs and a duplicate, denies an
unattested contender, terminates both clients before revoking and releasing A,
then obtains that Lease as B and replays the committed prefix without
republishing effects. A stale predecessor cannot clear B's Lease; B renews
and releases it normally. The former separate Lease API test is redundant with
this stronger witness. This is not a deployed SIGKILL-to-READY/FIX or downstream
convergence certification.

Use these steps for a dedicated integration run:

1. Create an isolated, disposable Broker. Do not use the canonical kind cluster.
2. Create two distinct run-owned Kafka topics (commands and events), each with one partition. Check that the Group and Transaction coordinators are ready.
3. Run the tests with the isolated Broker and topics:

```sh
SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS=127.0.0.1:39092 \
SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC=your-disposable-commands-topic \
SIMPLEMATCH_KAFKA_CPP_API_SMOKE_EVENTS_TOPIC=your-disposable-events-topic \
SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE=1 \
ctest --test-dir out/build/full-native-dev --output-on-failure \
  -R '^RdkafkaCppApiBrokerTest\.'
```

Use the actual address of your isolated Broker. The example address is not a running service.
Keep both test topics private to this run. Dispose of the fixture even if a test
fails while a transaction is pending. Check container identity and ownership before cleanup.

Without the Broker and topic variables, normal CTest skips the Broker tests.
With `SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE=1`, the required transactional witnesses fail if the fixture is incomplete.
The Gradle `nativeTest` task rejects skipped tests. Do not count a skipped Broker test as a passed integration test.
For the **entire** Native suite, also create a completely fresh five-partition
`matching.commands` and `matching.events` pair on that **same disposable Broker**
before running CTest. The Driver test intentionally uses the production topic
names and requires an empty command journal at physical offset zero; **never**
point its bootstrap address at the canonical or another shared Kafka cluster.
After confirming the run-owned Broker identity and its empty source **and**
event journals, set `SIMPLEMATCH_NATIVE_DRIVER_ISOLATED=1` for that test run.
Without this explicit opt-in, the Driver test refuses to write to the canonical
topic names even if the generic Broker smoke variables were provided.
The Driver test commits its four command offsets, so do not rerun it against
the same source journal. Use a new run-owned Broker rather than resetting or
deleting source offsets. Full-suite 0-SKIP qualification also requires an
independently scoped Kubernetes Lease API fixture for the Driver test.
Create an initially unheld 15-second Lease named `matching-partition-00` in
a disposable namespace beginning with `l2s-`. Use a short-lived token from a
ServiceAccount limited to get/patch/update on that one named Lease.
Supply its HTTPS API server, token-file path, CA path, namespace and Lease
name using `SIMPLEMATCH_KUBERNETES_LEASE_API_SERVER`,
`SIMPLEMATCH_KUBERNETES_LEASE_TOKEN_PATH`,
`SIMPLEMATCH_KUBERNETES_LEASE_CA_PATH`,
`SIMPLEMATCH_KUBERNETES_LEASE_NAMESPACE` and
`SIMPLEMATCH_KUBERNETES_LEASE_NAME`.
`SIMPLEMATCH_KUBERNETES_LEASE_CURRENT_HOLDER` identifies the prospective
predecessor (for example, `matching-0:test-pod:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa`);
it must not already hold the initial Lease. Do not reuse the predecessor's
incarnation as the successor. Record the Lease UID and holder/resourceVersion
transitions; remove the short-lived token and exact run-owned fixture on completion.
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
cmake --preset full-native-dev
cmake --build --preset full-native-dev --target simplematch_matching_capacity_envelope_test --parallel 2
out/build/full-native-dev/simplematch_matching_capacity_envelope_test --gtest_filter='MatchingCapacityEnvelopeTest.*'
```

The CMake configuration excludes this executable from `ALL` and CTest. It does not run during `nativeTest` or
`verifyAll`. Its 400-book scenario accepts one Core Open Barrier and 819,200 non-crossing orders.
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
out/build/full-native-dev/simplematch_matching_capacity_envelope_test \
  --gtest_filter='MatchingCapacityEnvelopeTest.RefillsOneBookAfter1024PerSideCancellation'
```

The 400-instrument staged sequence is `DISABLED_Staged400Books1024PerSide`.
It requires both an exact GoogleTest filter with `--gtest_also_run_disabled_tests` and the
`SIMPLEMATCH_HIGH_ENVELOPE_APPROVAL=RUN_2457600_CORE_COMMANDS` environment value. It will not
run from ordinary CTest or the default opt-in test filter. Before running this expensive test,
check current CPU and memory headroom and apply external resource and elapsed-time bounds.

The Core-only run exceeds the Local daily distinct-command limit and is not a
deployment acceptance workload.

## Optional constructor and fingerprint memory profiles

The following target is separate from default CMake `ALL` and CTest. The default invocation
prints source-backed object sizes and samples a small Runtime and an 8,192-node map proxy:

```bash
cmake --build --preset full-native-dev --target simplematch_matching_memory_envelope_test --parallel 2
out/build/full-native-dev/simplematch_matching_memory_envelope_test \
  --gtest_filter='MatchingMemoryEnvelopeTest.*'
```

The high-capacity constructor profile needs `SIMPLEMATCH_RUN_MEMORY_ENVELOPE_FULL=1` and an
exact GoogleTest filter. It applies a 2 GiB process virtual-memory limit on Linux before
allocating its 400-book Core, 1,048,576-slot Runtime Ring, and empty Coordinator.

The 1,000,000-node fingerprint *proxy* needs the exact
`SIMPLEMATCH_MEMORY_PROXY_APPROVAL=RUN_1000000_PROXY_NODES` environment value, an exact filter,
and `--gtest_also_run_disabled_tests`. It also applies a 2 GiB process virtual-memory limit.
The proxy has the same key/value shape as the private Coordinator map, but it is not the actual
Kafka command ingestion path. Both profiles should run under an external elapsed-time bound.

See [`matching-capacity-issue-217.md`](archive/matching-capacity-issue-217.md) for the
independent memory measurements and their resource bounds. These profiles are
optional diagnostic tools, not additional staging/production acceptance workloads.

## Opt-in Local 400-book populated memory and deterministic replay

The separate Native memory target also contains a **disabled-by-default** Local
`LOCAL_5_400` workload. Run it with an exact filter and explicit opt-in, in a
standalone process (the example uses the lightweight non-messaging preset):

```bash
cmake --preset dev-debug
cmake --build --preset dev-debug --target simplematch_matching_memory_envelope_test --parallel 2
SIMPLEMATCH_RUN_LOCAL_400_ENVELOPE=1 timeout 900s \
  out/build/dev-debug/simplematch_matching_memory_envelope_test \
  --gtest_also_run_disabled_tests \
  --gtest_filter='MatchingMemoryEnvelopeTest.DISABLED_Local400BooksPopulatedFillOnceAndDeterministicReplay'
```

The test requires Linux `/proc/self/status`, `getrusage`, at least 4 GiB of
host `MemAvailable`, and a fully visible cgroup v2 ancestry with at least
4 GiB of effective headroom (or verified unlimited memory across its ancestors).
Unknown, hidden, or cgroup v1 limits cause the opt-in test to skip. It applies
a 3 GiB process-wide `RLIMIT_AS` before constructing the Local
Core, Runtime, and Coordinator. Unmet preflight requirements skip the test;
resource exhaustion or an incorrect command/output contract fails it. The
declared limit bounds the opt-in process's virtual address space; it does not
certify the entire deployed Local Kubernetes workload or establish that all
Kubernetes stress/recovery tests complete without OOM.

Each of two sequential runs creates 400 actual books and processes a fresh
five-partition Open Barrier plus **819,200 unique non-crossing new orders**
(1,024 per side per book). The real Coordinator verifies one published event
per order in an EOI-sealed atomic batch, simulated atomic commit,
and final completion with no pending inputs or outputs. The offline
fixture acknowledges already committed transactions without a Broker; these
are not Kafka Broker acknowledgments. Results print
the actual accepted, ACKed and committed counts; the process's cumulative
`ru_maxrss`/`VmHWM` peak; Runtime input/output ring high-water marks; observed
Pending peak; and an ordered checksum of published key/value bytes and source
offsets, which must match between runs. The checksum covers output replay,
not an inaccessible private Core state checksum.

While the first order's publication is still unacknowledged, the test submits
offset 2 and requires explicit `kInputBackpressured` without changing input
or commit progress. After simulated atomic commit of offset 1, it retries the
same offset-2 record and requires acceptance. Successful complete runs emit
`LOCAL_400_BACKPRESSURE_RESUMED=PASS`.

The Coordinator conservatively reserves the full theoretical maximum output
before accepting another distinct command. With Local Pending capacity of
819,201, each atomic command requires completion before subsequent admission.
Consequently this sequential fill-once workload does **not** establish the
resident RSS of 819,201 simultaneously occupied Pending entries; the test
reports that unmeasured envelope explicitly as **UNVERIFIED**.
