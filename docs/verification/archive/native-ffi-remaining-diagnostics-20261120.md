# Native FFI remaining-diagnostics continuation — Issue #210

Date: 2026-11-20 (Asia/Taipei). Starting `master`:
`5cb2ed0b15940e0a539373212b64736c31f30325`.

## Scope and decision criteria

This is a source-aligned continuation of the previously reviewed 35
memory/FFI/object-safety diagnostic locations, **not** a global clang-tidy
cleanup. Changes must preserve C++20/Google style, Matching's fixed-capacity
and zero-allocation contracts, Kafka wire/ACK/queue-full/fatal behavior,
Lease fencing, C/POSIX ABI, concurrent memory ordering, and the allocation
probe's non-recursive global `new` interception. A diagnostic is not a
confirmed defect, and an analyzer count is not the acceptance criterion.

## Implemented changes

### Typed librdkafka fixture publication

`matching-engine/tests/matching_kafka_fixture_publisher.cpp` replaces two
`rd_kafka_producev` vararg call sites with one `publish_command` helper
that builds a fixed `std::array<rd_kafka_vu_t, 6>` using C++20 designated
initializers: topic, partition, key, value, headers, and
`RD_KAFKA_MSG_F_COPY`. It calls the counted-array API
`rd_kafka_produceva`, wraps its owned failure object in
`std::unique_ptr<rd_kafka_error_t, KafkaErrorDeleter>`, and transfers
the header list only after a successful publication. The key and payload
are mutable owned strings alive until the synchronous COPY call returns.
The existing fixture/barrier error prefixes and generic FATAL reporting
are retained.

The pinned vcpkg librdkafka **2.12.0** implementation in
`src/rdkafka_msg.c` has parallel `producev`/`produceva` message construction,
partitioner, and caller-header ownership paths. However `produceva`
allocates an `rd_kafka_error_t` on queue-full, fatal, and other immediate
failure cases; `producev` returns a bare error code. Therefore the
production publisher intentionally retains its existing `producev` and
its logically-const COPY payload cast. Moving production to `produceva`
would change the no-additional-heap-allocation failure contract and
does not fix payload constness. This is a **source-proven design constraint**,
not an unfinished mechanical replacement.

### SPSC storage layout

`matching-engine/include/simplematch/matching/disruptor/spsc_channel.hpp`
removes the redundant persistent one-element `gates_` array. A temporary
`std::array<const Sequence*, 1>` is passed to the RingBuffer constructor;
the synchronous `GatingSequences` constructor copies its elements into its
own vector before the temporary expires. The `consumed_` sequence remains
constructed before `ring_`; atomic operation and gating semantics remain
unchanged. Clang record-layout measurements for
`DisruptorSpscChannel<int>` on the local x86-64 toolchain show
`sizeof` **512 → 448 bytes**, both with 64-byte alignment. This is a
single-instantiation layout result, not an asserted throughput gain.

### Baseline rationale correction

The previous residual CSV now distinguishes `CURLOPT_TIMEOUT_MS`, which
expects a checked `long` vararg, from `CURLINFO_RESPONSE_CODE`, which
expects a `long*`. Substituting an arbitrary `int64_t` would risk an ABI
mismatch; the typed chrono and HTTP-result seam already isolates these
details from callers.

## Verification

| Test/analysis | Source-aligned result |
| --- | --- |
| `dev-debug` build and CTest | PASS, 144/144 |
| `ci-fast` build and CTest | PASS, 144/144 |
| `ci-sanitize` (ASan/UBSan) build and CTest | PASS, 144/144 |
| `full-native-dev` messaging build and CTest | PASS, 163/163; 163/163 after final fixture edit |
| Independent `full-messaging-sanitize` build and CTest | PASS, 163/163 with ASan/UBSan and leak detection enabled |
| Focused GCC TSan | PASS, 95/95 |
| Loopback-only fixture negative probe | Expected nonzero delivery timeout, no crash; **not** a live Kafka ACK test |
| LLVM 21.1.8 full messaging clang-tidy | Exit 0, zero source parser errors |
| Final same-configuration fixture TU rescan | Exit 0, zero source parser errors; two new style findings removed, none added |
| Google changed-line formatting and Git whitespace check | PASS |

The full LLVM report covered the SPSC change and initial typed fixture
version; only the fixture changed subsequently, to use `const KafkaError`
and an explicit `!= 0` conversion for the vendor's `int` fatal flag.
The fixture alone was rescanned with unchanged check options, replacing
its warning identities in the full snapshot. **This is not a second full
all-translation-unit scan.** The 31 source files recorded by the
source-hashed inventory match current content.

Source-owned unique warning sites, identified as
`(relative path, line, complete check tag)`:

| Metric | Prior | Current |
| --- | ---: | ---: |
| All native categories | 916 | **913** |
| Memory/FFI/object-safety categories | 35 | **32** |

The two fixture vararg sites and the SPSC padding site are gone. Two
newly exposed fixture-only diagnostic families (`misc-const-correctness`
and `readability-implicit-bool-conversion`) were fixed before the final
inventory. No new target-family sites were accepted as regressions.

Local ignored evidence directory:

`out/verification/native-clang-tidy/issue-210/ffi-remaining-20261120/`

- Full report `full-clang-tidy-report.log` SHA-256:
  `66200048a0288ee02d8b5a2bd2bb06283a8a05329d6215c24d92805460a20b36`.
- Focused report `fixture-final-focused-tidy.log` SHA-256:
  `f2a024f6125f5f6a75a9d669de7b9df89819dd053d794608dccda85993bd2dcd`.
- `final-source-aligned-ledger.json`: exact warning identities,
  31 source file hashes, full and focused report digests.
- Build/CTest logs for four standard native configurations, the separate
  messaging ASan/UBSan configuration, focused GCC TSan, and the fixture
  loopback negative probe.

The remaining **32** positions are individually preserved in
[`native-ffi-remaining-residual-20261120.csv`](native-ffi-remaining-residual-20261120.csv).

## Remaining root-cause decisions

| Kind | Locations | Justified disposition |
| --- | ---: | --- |
| Allocation-counting global `new/delete` instrumentation | 17 | Primitive `malloc`/`aligned_alloc`/`free` avoid recursive global allocation; smart-pointer substitution would invalidate the test |
| Runtime-sized non-relocatable atomic storage | 2 | Existing unique-owner contiguous atomic arrays match dynamic ring capacity; unrelated vector reallocation is unsafe |
| Deliberate remaining padding/layout | 2 | Initialization dependency, cache-line placement and performance require explicit measured restructuring, not analyzer-suggested field order |
| Mutable process-wide atomics | 3 | Signal callbacks and allocation-counting scopes require mutable state |
| libcurl ABI `long` | 2 | `CURLOPT_TIMEOUT_MS` requires `long`; `CURLINFO_RESPONSE_CODE` requires `long*`; typed request interface already isolates both |
| OpenSSL SHA byte representation | 1 | Legal byte aliasing under the pinned allocation-free SHA path; changing hashing API needs equivalent allocation/failure proof |
| Production Kafka varargs and COPY constness | 2 | `producev` retains no additional error allocation; `RD_KAFKA_V_VALUE` requires mutable pointer but COPY retains immutable record semantics |
| POSIX `getrusage` union access | 3 | Correct OS ABI, `ru_maxrss` read after successful call with existing units preserved |
| **Total** | **32** | No broad suppression or vendor-library modification |

The count must not be represented as 32 outstanding memory-safety bugs.
There is no source-supported way to force every remaining warning to zero
without relaxing a compatibility/performance contract, changing the
analysis policy, or merely moving the low-level operation to another file.

## Limits

No actual Kafka broker success ACK or wire-byte integration was run;
the loopback probe tested an expected delivery failure only. No injected
libcurl OOM/header-allocation failure, Kubernetes live cluster, Hosted CI,
or full production-like `verifyAll` was run. The separate strict
five-second Lease deadline/clock-skew design remains unresolved and is
not claimed as fixed by this warning-remediation work.
