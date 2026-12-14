# Matching Kafka: librdkafka C++ API migration (2026-11-24)

Status: **local source/build/native broker verification PASS with stated gaps**.
Baseline: `master` HEAD `0693ba51` plus preserved uncommitted A-E
Lease/Market Data changes. No commit, push, canonical kind or registry access.

## Scope and decision

The owner requested migration of **all project-owned Native Kafka calls**
from `<librdkafka/rdkafka.h>` C functions to the librdkafka **2.12.0**
C++ interface `<librdkafka/rdkafkacpp.h>`. This is a transport API
change, **not** permission to introduce Kafka Transactions, modify
wire identity, change ownership semantics or remove the two SPSC rings.
The L2 transaction/fencing design remains separate and not production
certified; see
[Matching Local safety and verification](../../plans/matching-local-safety-and-verification.md).

Affected paths:

- `matching-engine/src/rdkafka_runtime_adapter.cpp`: replace C
  `rd_kafka_t`, `rd_kafka_message_t`, C partition lists/configuration,
  `rd_kafka_producev` and callback with
  `RdKafka::KafkaConsumer`, `RdKafka::Producer`,
  `RdKafka::Message`, `RdKafka::TopicPartition`,
  `RdKafka::Topic`, `RdKafka::Conf` and
  `RdKafka::DeliveryReportCb`.
- `matching-engine/include/simplematch/matching/runtime/rdkafka_runtime_adapter.hpp`:
  use `RdKafka::ErrorCode` instead of exposing C
  `rd_kafka_resp_err_t` in its internal recovery query helper. Public
  `DirectPartitionKafkaConsumer` and `MatchingEventPublisher` domain
  interface method signatures are unchanged.
- `matching-engine/tests/matching_kafka_fixture_publisher.cpp`:
  replace the C fixture Producer, C Headers, C callback and
  `rd_kafka_produceva` with C++ `Producer::produce` and
  RAII-managed `RdKafka::Headers`, retaining the exact literal
  `simplematch.fixture=matching-kafka-fixture-v1`.
- `matching-engine/tests/matching_messaging_adapter_test.cpp`:
  compile-time C++ error-type contract and an opt-in real-broker
  binary key/value, no-offset, explicit commit, seek/replay test.
- `CMakeLists.txt`: both runtime messaging library and fixture
  executable now link imported `RdKafka::rdkafka++`; installed CMake
  target transitively links `RdKafka::rdkafka` as required by vendor
  implementation.

The codebase was scanned for `rd_kafka_*` function calls,
`RD_KAFKA_*` constants and direct `<librdkafka/rdkafka.h>`
includes in project-owned C++ files: **zero remaining sites** after
migration. The underlying third-party C library continues to exist
behind the C++ wrapper and is not removed from vcpkg.

## Compatibility reasoning

| Existing contract | C++ API implementation | Evidence |
| --- | --- | --- |
| One explicitly assigned partition | `KafkaConsumer::assign` with `Topic::OFFSET_STORED` | source + real broker |
| No automatic commit/store | identical `enable.auto.commit=false`, `enable.auto.offset.store=false` | source |
| Poll assigned Kafka messages | `KafkaConsumer::consume`, **never** inherited `Handle::poll` | source + real broker |
| Byte-exact key/payload | `Message::key_pointer/key_len`, `payload/len` | real broker embedded NUL test |
| Commit caller-specified **next offset** | `KafkaConsumer::commitSync(vector<TopicPartition*>)` | real broker persisted next |
| Retained bounds and offset query | `query_watermark_offsets`, `committed`, `seek` | real broker, existing retry unit tests |
| Idempotent nontransactional publication | same `enable.idempotence=true`, `acks=all`, `RK_MSG_COPY` | source + real broker |
| Delivery callback context ownership | `DeliveryReportCb::dr_cb(Message&)` + `Message::msg_opaque()` | source + live ACK |
| Callback status possibly persisted | `Message::status()` classification | source-level parity; failure injection open |
| Producer flush/destruction | `Producer::flush(timeout)`; callback outlives Producer | source + live ACK |
| Fixture headers and partitions | `Headers::add` and ownership transfer only on successful enqueue; original 0..14 routing | source + Kafka fixture |
| Event/Trade ID and Protobuf contract | no modifications to encoders, MatchingCore or identity preimage | source diff |

The C++ API is a vendor-provided C++03-compatible wrapper; the
application adds its own C++20 RAII value semantics with
`std::unique_ptr`, immutable record arguments and explicit callback
lifetimes. The C++ `produce` overload still accepts mutable payload
`void*` even when copying input; the runtime retains a narrow
`const_cast` under `RK_MSG_COPY`, without a new hot-path payload
allocation. No new locks are introduced and both existing SPSC
channels are retained. C++ `TopicPartition` instances are owned by
`std::unique_ptr`; the temporary vector passed to the vendor API is
a borrowed view, not an owning container.

**Important boundaries:** `KafkaConsumer::assign` remains manual
assignment, not a real joined Consumer Group generation. This
migration does not address L2 stale transaction initialization,
Kafka Offset rollback across Pods, unknown transaction outcome or
Kafka/PG/FIX end-to-end exactly-once semantics.

## TDD, build and offline verification

Before the implementation change, a new compile-time contract test
expected `detail::KafkaOffsetQueryAttempt::error` to be
`RdKafka::ErrorCode`. Its initial source-aligned compilation failed
as expected (`RdKafka` namespace absent in the C-only header);
after replacing the header and implementation the same test compiled
and passed. The other existing retry, timeout, pointer and Coordinator
tests retained their public behavior.

```text
cmake --build out/build/full-native-dev -j2                 PASS
ctest --test-dir out/build/full-native-dev -j2
  179 enumerated; 178 PASS, 1 broker-only test SKIPPED (no fixture configured)
RdkafkaRuntimeAdapterTest.*                               9/9 PASS
git diff --check                                           PASS
git clang-format --diff HEAD (adapter/header)              NO CHANGES
```

### Static analysis and independent review

An initial LLVM clang-tidy 21.1.8 invocation using the GCC-generated
`full-native-dev/compile_commands.json` exited nonzero because the
analyzer does not accept GCC C++ module flags (`-fmodules-ts`,
`-fmodule-mapper`, `-fdeps-format`). This was a **tool argument failure**,
not evidence of broken source. A separately created, ignored
`out/verification/kafka-cpp-api-migration-20261124/tidy-compile-db`
removed only those GCC-specific arguments, without changing source or
CMake settings. Running clang-tidy on the runtime adapter, fixture
publisher and adapter tests against this database returned **exit 0**.
It still emitted 258 advisory warnings spanning project headers,
existing implementation sites and new code (108 warnings on those
three migrated source files). These warnings are **not claimed clear**:
many are pre-existing magic-number, public-struct, include-owner and
low-level API diagnostics. Review each site by semantics before any
future refactor; no blanket suppressions or automatic fixes were used.
The retained reports are `clang-tidy.log` (unsupported GCC flags)
and `clang-tidy-sanitized.log` (exit 0, advisory diagnostics).

Independent **Standards** and **Spec/semantic compatibility** reviewers
reported no source-confirmed new P0/P1/P2 defects in the Kafka C++
migration. A lower-priority diagnostic change remains: vendor error
messages now use `RdKafka::err2str()` where the old C helper also
included the symbolic error name. There is no observed change to
error classification or fail-closed decisions, but exact error-message
text parity was not a tested contract.

The broker-only CTest is deliberately gated by both
`SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS` and
`SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC`. Without both, it skips and
never touches an unknown shared broker. Provision a new isolated
single-partition topic first; do not point it at canonical Kubernetes:

```sh
SIMPLEMATCH_KAFKA_CPP_API_SMOKE_BROKERS=127.0.0.1:9092 \
SIMPLEMATCH_KAFKA_CPP_API_SMOKE_TOPIC=sm-cpp-api-migration-witness-20261124 \
ctest --test-dir out/build/full-native-dev --output-on-failure \
  --tests-regex '^RdkafkaCppApiBrokerTest'
```

## Real Kafka 4.3.1 isolated migration witness

Disposable container
`simplematch-kafka-cpp-api-lab-20261124`, labeled with
`simplematch.io/lifecycle=disposable` and
`simplematch.io/managed-by=cpp-api-migration-witness`;
`apache/kafka:4.3.1` pinned image
`sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837`.
Docker context `default`, one broker, RF1 topic, localhost port
`127.0.0.1:9092`, CPU 2 and memory 2 GiB limits; observed Broker
memory 322.4 MiB. Never used the canonical `simplematch-live-*`
containers or `localhost:5001` registry.

Observed source-aligned native result:

```text
RdkafkaCppApiBrokerTest.PreservesBinaryRecordAndCommittedOffsetAcrossAdapters
1/1 Passed, 2.02 sec, source-aligned PASS
```

The test passed `binary-key\0part` (15 bytes) and
`binary-value\0payload` (20 bytes), observed both byte-exact after
Kafka consumption, checked absent group offset initially, committed
the correct next offset, queried it back, sought and replayed
the record. A second native fixture publisher sent three existing
Matching protobuf commands to the same topic; an independent
cached Kafka Java client 4.2.1 inspector observed:

```text
RECORD 0 offset=0 ts=1795514547994 keyBytes=15 valueBytes=20 matchingFixtureHeader=false
RECORD 1 offset=1 ts=1795514564396 keyBytes=36 valueBytes=248 matchingFixtureHeader=true
RECORD 2 offset=2 ts=1795514564396 keyBytes=36 valueBytes=271 matchingFixtureHeader=true
RECORD 3 offset=3 ts=1795514564396 keyBytes=36 valueBytes=271 matchingFixtureHeader=true
CPP_FIXTURE_WIRE_ASSERTIONS_PASS
```

The fixture Header string/bytes and creation timestamps were
validated; passing `timestamp=0` through the C++ overload retains
the vendor's “current time” behavior, also confirmed in its 2.12.0
source. This inspector was a one-time disposable verification script,
not a retained long-lived test or a native Message consumer.

Preserved ignored logs:

- `out/verification/kafka-cpp-api-migration-20261124/full-native-ctest.log`
- `out/verification/kafka-cpp-api-migration-20261124/native-cpp-broker-test.log`
- `out/verification/kafka-cpp-api-migration-20261124/cpp-fixture-broker.log`

The exact lab container was inspected and stopped. With `--rm`,
`docker inspect` then returned `no such object`, and the temporary
Java source/class were removed. No broad pruning or other Docker
changes were performed.

## Explicit unverified areas

- **Performance parity:** no comparative hot-path throughput, P99,
  memory-allocation or callback-tail-latency benchmark was run.
- **Adverse Broker failure parity:** delayed ACK, full queue, fatal
  callback overflow and network partition were not injected against
  the new C++ producer; existing fail-closed/timeout unit tests still
  pass but are not broker fault-injection evidence.
- **L2 transactional parity:** C++ wrapper exposes producer transaction
  APIs, but no production Kafka Transaction was introduced. The
  previously demonstrated reverse `InitProducerId` fencing and
  manual-group-offset-regression hazards remain unresolved.
- **Full Production scale:** not attempted; unrelated to the focused
  broker interface migration correctness test.

Do not interpret this C++ API migration PASS as certification of the
later L2 transaction design or cross-Pod ownership handover.
