# Issue 210: Native FFI RAII and bounded-safety follow-up

Date: 2026-11-20 (Asia/Taipei). Baseline: `master`
`5a067e21322da2954ba7c5e8e8263875e37d8701`.

## Scope and implementation

This follow-up implements the bounded safety improvements specified in
[the Native FFI modernization plan](../../plans/archive/native-ffi-resource-safety-modernization-20261120.md).
The earlier Issue #210 batch had 39 deliberately retained diagnostic
locations out of its original 140 target positions. These warnings are
not necessarily memory-safety defects.

Changes to project-owned source:

- `kubernetes_lease_ownership_adapter.cpp`: `CurlEasy` and `CurlHeaders`
  use `std::unique_ptr` with named `noexcept` custom deleters. Each GET or
  PATCH uses a request scope which resets libcurl's borrowed pointer
  options before local headers, request payload and callback context die.
  All relevant `setopt` and `getinfo` statuses are checked. The callback
  retains `noexcept`, overflow and exception handling. `long` remains at
  the required C ABI; the C++ caller supplies a checked chrono duration.
- `rdkafka_runtime_adapter.cpp`: named non-throwing deleters now own
  configuration, client handle, partition lists, polled messages and
  error objects. A configuration transfers ownership only after a
  successful `rd_kafka_new`; failure destroys the still-owned config.
  A producer is destroyed before the callback state it borrows.
  The partition lookup uses the library lookup API, not indexed access
  into its C pointer array. Flush/close behavior remains explicit.
- `matching_kafka_fixture_publisher.cpp`: configuration, producer, and
  headers have RAII owners. Headers are released only after successful
  publication transfers ownership to librdkafka; failure destroys them
  locally. Fixture callback state outlives the producer.
- `deterministic_matching_core.cpp`, `matching_event_encoder.cpp`, and
  `matching_capacity_benchmark.cpp`: guarded array indices now use
  checked access, while valid-input hash, UUID and benchmark values
  are preserved.
- `matching_memory_envelope_test.cpp`: resource field parsing returns
  an optional numeric value rather than mutating output pointers;
  required fields and Linux `ru_maxrss` semantics remain unchanged.

The developer workflow also records structural invariants, deliberate
interface seams and evidence-based correctness/performance decisions.

## Local verification and source alignment

| Verification | Result |
| --- | --- |
| `dev-debug` CMake build and CTest | PASS, 144/144 |
| `ci-fast` CMake build and CTest | PASS, 144/144 |
| `ci-sanitize` (ASan/UBSan) build and CTest | PASS, 144/144 |
| `full-native-dev` messaging build and CTest | PASS, 163/163; 163/163 rerun after final FFI corrections |
| Focused GCC ThreadSanitizer | PASS, 95/95 |
| LLVM 21.1.8 full messaging clang-tidy | Exit 0, no parser errors |
| Final same-configuration focused Kafka and curl TU rescans | Both exit 0, no parser errors |
| Google changed-line formatting / `git diff --check` | PASS |
| Independent C++20/Google/ownership reviewer | No new source-proven P0–P2 |

The first full scan covered the implementation before the final Kafka
partition lookup and curl chrono-interface adjustment. **Only those two
translation units changed after that scan**; their final source was
rescanned with the same full-check options. A 31-file translation-unit
hash comparison confirmed that the other full-scan inputs were unchanged.
This combined source-aligned inventory is **not** a second complete
all-TU scan after the last two changes.

Local ignored verification output:

`out/verification/native-clang-tidy/issue-210/ffi-raii-20261120/`

- Full scan: `full-clang-tidy-report.log`, SHA-256
  `e757fced3e9020a066f40187a91bd85cc8f19bfe018ba42d35d66b13453876b4`.
- Final focused scans: `rdkafka_runtime_adapter-final-tidy.log` and
  `kubernetes_lease_ownership_adapter-final-tidy.log`.
- `final-composite-inventory.json`: report digests, source hashes,
  remaining target identities and counts.
- Native build/CTest and TSan output logs for the results above.

At the source-owned `(relative path, line, full check tag)` level:

| Metric | Previous | Current |
| --- | ---: | ---: |
| All Native unique warning locations | 927 | 916 |
| FFI/memory/object-safety diagnostic groups | 39 | 35 |

The current **35** locations are individually preserved in
[`native-ffi-raii-followup-residual-20261120.csv`](native-ffi-raii-followup-residual-20261120.csv).
Among the previous 39, three guarded array positions, one mutable
output parameter, and one publisher-padding location were eliminated.
A new `google-runtime-int` cast diagnostic exists in the libcurl wrapper
in addition to the required `long*` response status. Thus the net
reduction within these check groups is four, not an assertion that
all retained C ABI and instrumentation operations can disappear.

## Retained technical contracts and limits

- **C ABI:** `CURLINFO_RESPONSE_CODE` requires `long*`; curl `setopt`
  requires correctly sized `long` values. The OpenSSL byte cast and
  POSIX `rusage` union are still legal and intentional platform/library
  representations. `rd_kafka_producev` and its typed macros remain until
  `produceva` error ownership, payload constness and hot-path throughput
  are proven equivalent. Production `RD_KAFKA_MSG_F_COPY` is unchanged.
- **Instrumentation:** global `new/delete` allocation counting intentionally
  calls primitive allocators without recursion. Replacing those calls with
  general STL allocating wrappers invalidates the probe.
- **Concurrency and layout:** non-relocatable runtime atomic storage,
  mutable signal/probe state and deliberate initialization/cache layout
  are retained. Producer callback contexts are now explicitly destroyed
  only after their producer has been destroyed.

No full `verifyAll`, Hosted CI, live Kafka broker, Kubernetes/kind cluster,
or real libcurl OOM/fault-injection test was executed. The TSan target
does not include the optional Kafka messaging adapter. The full Native
messaging CTest is not a substitute for a live broker end-to-end result.
The separate strict-five-second Lease deadline/clock-skew design remains
unresolved by this FFI ownership work.
