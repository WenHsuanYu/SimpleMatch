# Native verification through Gradle

Run `./gradlew nativeTest` from the repository root.
The task configures and builds `dev-debug`, then executes the existing CTest suite.
Install the normal CMake, Ninja, compiler, and vcpkg prerequisites first.
Set `VCPKG_ROOT` to the existing vcpkg installation.
This task does not install host tools or start Docker resources.

CMake and CTest remain the native build and assertion owners.
Gradle calls them directly without a Shell launcher or a Java copy of their tests.
Normal dependency and compilation caches remain available.
CTest executes on every invocation and rejects empty, failed, skipped, or disabled results.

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

The existing CTest capacity benchmark checks actual native command/event integrity and deterministic replay.
The runtime-driver suite also includes bounded 10,000-command local-day replay.
S5 retires the separate ten-cycle Shell loop and its aggregate schema.
See the [disposition](../plans/archive/shell-test-reduction-s5.md) for the intentional verification loss.
Native results do not prove Kafka delivery, Kubernetes recovery, a wall-clock soak, or production capacity.

## Isolated Kafka Broker tests

The messaging-enabled CTest suite includes two tests that require a real Kafka Broker.
Neither test starts a Broker. Do not connect these tests to a shared or canonical Kafka installation.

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

Use these steps for a dedicated integration run:

1. Create an isolated, disposable Broker. Do not use the canonical kind cluster.
2. Create a new Kafka topic with one partition. Check that the Group and Transaction coordinators are ready.
3. Run the tests with the isolated Broker and topic:

```sh
SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS=127.0.0.1:39092 \
SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC=your-disposable-topic \
SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE=1 \
ctest --test-dir out/build/full-native-dev --output-on-failure \
  -R '^RdkafkaCppApiBrokerTest\.'
```

Use the actual address of your isolated Broker. The example address is not a running service.
Keep the test topic private to this run. Check container identity and ownership before cleanup.

Without the Broker and topic variables, normal CTest skips both tests.
With `SIMPLEMATCH_KAFKA_CPP_API_REQUIRE_FIXTURE=1`, the transactional test fails if either variable is missing.
The Gradle `nativeTest` task rejects skipped tests. Do not count a skipped Broker test as a passed integration test.
CTest serializes only these two Broker tests with a shared `RESOURCE_LOCK`, because
they operate on the same disposable topic and would otherwise race on end offsets
when Native test parallelism exceeds one. Other CTest cases remain parallelizable.
The old `SIMPLEMATCH_KAFKA_CPP_API_STABLE_GROUP` setting is no longer required.

The 2026-11-27 isolated Kafka 4.3.1 run passed both Broker tests.
The source-aligned Debug suite passed **215/215** tests. ASan/UBSan also passed **215/215**, with no skips.
The source hash and the final test logs are in
`out/verification/native-kafka-stable-offset-20261127/`.
The source-current independent Standards and Spec review found no remaining P0–P2 issue.
This evidence covers one isolated Broker. It does not certify multi-Broker failover,
Consumer Group generation fencing, or a complete Matching Driver restart.

## Optional 150-book saturation check

The regular CTest capacity benchmark immediately cancels each resting order. It verifies
command processing and replay, but it does not fill both sides of every order book.

Use this separate target to check the complete local Matching Core envelope:

```bash
cmake --preset full-native-dev
cmake --build --preset full-native-dev --target simplematch_matching_capacity_envelope_test --parallel 2
out/build/full-native-dev/simplematch_matching_capacity_envelope_test --gtest_filter='MatchingCapacityEnvelopeTest.*'
```

The CMake configuration excludes this executable from `ALL` and CTest. It does not run during `nativeTest` or
`verifyAll`. Its 150-book scenario accepts one Core Open Barrier and 307,200 non-crossing orders.
Each book holds 1,024 buy orders and 1,024 sell orders. The test rejects 300 additional orders,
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
4,096 orders on each side, cancels all 8,192 orders, and fills both sides again. It requires
24,577 accepted Core commands including Open Barrier. It checks the per-phase order count,
event semantics, serialized key/value digests, and final deterministic Core state. Run:

```bash
out/build/full-native-dev/simplematch_matching_capacity_envelope_test \
  --gtest_filter='MatchingCapacityEnvelopeTest.RefillsOneBookAfter4096PerSideCancellation'
```

The 150-instrument high-capacity sequence is `DISABLED_StagedHigh150Books4096PerSide`.
It requires both an exact GoogleTest filter with `--gtest_also_run_disabled_tests` and the
`SIMPLEMATCH_HIGH_ENVELOPE_APPROVAL=RUN_3686400_CORE_COMMANDS` environment value. It will not
run from ordinary CTest or the default opt-in test filter. Before running this expensive test,
check current CPU and memory headroom and apply external resource and elapsed-time bounds.

The high-capacity Core-only run supplements the required local fill-once acceptance.
Manifests and capacity arithmetic check the staging/production template contract.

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
allocating its 150-book Core, 2,097,152-slot Runtime Ring, and empty Coordinator.

The 4,000,000-node fingerprint *proxy* needs the exact
`SIMPLEMATCH_MEMORY_PROXY_APPROVAL=RUN_4000000_PROXY_NODES` environment value, an exact filter,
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
per order, delivery submission and persisted ACK, contiguous next-offset
commit, and final completion with no pending inputs or outputs. The offline
fixture supplies `kPersisted` delivery callbacks to the Coordinator; these
are not Kafka Broker acknowledgments. Results print
the actual accepted, ACKed and committed counts; the process's cumulative
`ru_maxrss`/`VmHWM` peak; Runtime input/output ring high-water marks; observed
Pending peak; and an ordered checksum of published key/value bytes and source
offsets, which must match between runs. The checksum covers output replay,
not an inaccessible private Core state checksum.

While the first order's publication is still unacknowledged, the test submits
offset 2 and requires explicit `kOutputBackpressured` without changing input
or commit progress. After persisted ACK and commit of offset 1, it retries the
same offset-2 record and requires acceptance. Successful complete runs emit
`LOCAL_400_BACKPRESSURE_RESUMED=PASS`.

The Coordinator conservatively reserves the full theoretical maximum output
before accepting another distinct command. With Local Pending capacity of
819,201, each outstanding event requires ACK before subsequent admission.
Consequently this sequential fill-once workload does **not** establish the
resident RSS of 819,201 simultaneously occupied Pending entries; the test
reports that unmeasured envelope explicitly as **UNVERIFIED**. Existing
Standard 150-book opt-in coverage remains separate.
