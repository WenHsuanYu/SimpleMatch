# Issue 210: Native memory, FFI and object-safety diagnostics

Date: 2026-11-20. Scope: the previously classified **140** source-owned
warning sites in `FFI_MEMORY_OBJECT_SAFETY`; this is an engineering triage
category, **not** an assertion that all 140 sites are defects. Baseline:
`master` commit `3feefd2065fa793502b28269b5d0758e107b2310` and the
complete LLVM 21.1.8 full-messaging report retained in
`out/verification/native-clang-tidy/issue-210/next-three-post-full-report.log`.

The baseline had 1,028 deduplicated source-owned diagnostic sites overall,
of which 140 match 14 complete check-tag groups (15 individual check IDs;
the avoid-C-arrays warning has a combined tag). The classification uses
`(relative path, line, full check tag)` as its site identity. The complete
baseline catalog is `next-three-post-site-ledger.json` in the ignored
verification output. Every target baseline site has a source-specific row
and rationale in
`native-clang-tidy-issue-210-memory-ffi-safety-decisions-20261120.csv`.

## Acceptance criteria and style choices

Follow `/simplematch/AGENTS.md`, `docs/development/development-workflow.md`
and `docs/reference/native-static-analysis.md`. Apply code-review design
smell heuristics, module/ownership reasoning and targeted diagnosis for
real safety failures. Prefer Google-formatted, Jason Turner-style C++20
range, view, RAII and standard-container interfaces **only when they make
bounds, lifetime or ownership clearer**. No implicit change to public C
interfaces, Kafka/FIX/protobuf wire bytes, Matching event/commit order,
lease fencing, counter and allocator behavior, hot-path allocations, or
cache-line layout is acceptable merely to reduce a report-only warning.

The implementation maintains the same fixed-capacity storage and Kafka
delivery flags. Safe bounded changes include:

- `std::array<char, 512>` plus `.data()`/`.size()` for librdkafka-owned
  synchronous error messages; these retain the C function's mutable buffer
  and exact 512-byte capacity without allocating on the heap.
- `std::string_view` for fixed SHA hexadecimal alphabets and artifact
  status constants; `std::to_array` for constexpr test cases, plus
  `std::array` for immutable cgroup CPU path choices. Explicit conversion
  to `std::string` preserves the original decision/protobuf field types.
- Checked `std::array::at` in test fixtures and verified routing index,
  and `std::ranges::copy`/`transform` at fixed-capacity text/instrument
  boundaries after existing size validation. The checksum, pricing and
  Matching sequencing contracts are unchanged.
- Borrowed C++20 `std::span` for `main` argv views, borrowed view end
  iterators via `std::to_address`, and `std::span::subspan` for a bounded
  SHA-256 byte append. All retain the original raw byte representation,
  parser failure conditions and allocation behavior.
- Test fixture Kafka record payload strings are mutable ownings rather
  than casting away `const` for `RD_KAFKA_V_VALUE`. `RD_KAFKA_MSG_F_COPY`
  continues to copy the payload before returning. The production
  const input and its COPY contract remain untouched.
- `rusage` output for capacity tests uses a `std::uint64_t` reporting
  variable with an explicit cast from the Linux-defined `ru_maxrss`, still
  measured in KiB. The actual POSIX struct and syscall ABI are unchanged.

## Actual low-level fault-path hardening beyond the warning list

The existing Kubernetes Lease adapter's HTTP callback appended directly to
an owning `std::string` in a C callback. An allocation failure could throw
through libcurl. The callback now has an explicit `noexcept` contract,
catches all exceptions and returns zero to report an unsuccessful transfer,
so the existing Lease `refresh()` path records uncertainty rather than
allowing C++ unwinding across a C callback.

Its `curl_slist_append` helper previously overwrote the current linked
list pointer *before checking whether allocation succeeded*. With a
nonempty list, failure could lose the previous nodes. It now stores the
returned pointer separately, checks for failure, and only updates the list
owner on success. The existing exception cleanup can free previously
allocated nodes. In addition, the `CURLOPT_TIMEOUT_MS` and
`CURLOPT_POSTFIELDSIZE` C varargs now receive checked `long` arguments,
not potentially ABI-incompatible `milliseconds::rep` or `size_t` values.

These failure paths are source-level correctness hardening. The existing
public Lease tests do **not** inject real libcurl OOM or a malicious
HTTPS server; do not present ordinary CTest passes as proof of those
external failures. A future live/fault-injection test needs a properly
owned adapter HTTP seam and must not broaden the Matching hot-path
interface just for a private failure hook.

## Advised exclusions with source-proven reasons

No checker suppression, fabricated `const_cast`, implicit heap allocation
or release-order change is introduced for the deliberately retained
locations. Each retains its exact baseline diagnostic and reason in the
decisions CSV.

| Workstream | Original sites | Source contract or required follow-up |
| --- | ---: | --- |
| Dynamic atomic array | 2 | Disruptor `std::unique_ptr<std::atomic<SequenceNumber>[]>` has runtime capacity and cache-sensitive alignment. `std::array` cannot represent it; vector migration needs layout/TSan/performance proof. |
| Intentionally guarded hot-path and benchmark indices | 3 | HashInput capacity, validated instrument symbol length and fixed-size UUID benchmark layout have existing bounds; swapping accessors in measured loops requires a profiling/contract decision. |
| Test-only global new/delete instrumentation | 17 | `malloc/free/aligned_alloc` intentionally avoid recursion inside overriding global `new/delete`. Replacing with STL allocators would invalidate the zero-allocation regression test. |
| Namespace-private mutable atomics | 3 | The signal handler and allocation test RAII intentionally update state. The objects cannot be `const` without changing behavior. |
| Struct padding/layout | 4 | Analyzer field reorder can initialize Disruptor ring before its gating sequence or Matching runtime before its permit; cache alignment is intentional. No blind member reordering. |
| Typed librdkafka producev varargs | 3 | `RD_KAFKA_V_*` macros obey the C API. `rd_kafka_produceva` is a separate migration with owned-error/header ownership and throughput acceptance. |
| Production Kafka value constness | 1 | `RD_KAFKA_V_VALUE` demands mutable buffer pointer but `RD_KAFKA_MSG_F_COPY` copies a logically const record. An extra hot-path copy is not a safe automatic fix. |
| OpenSSL SHA256 byte cast | 1 | A checked `std::string_view` byte sequence is passed to a C interface requiring `const unsigned char*`. Character-object aliasing is legal; conversion to another API requires an explicit hash-equivalence and allocation test. |
| POSIX `rusage` union field | 3 | `ru_maxrss` is an OS-defined union member on glibc, read only after successful `getrusage`. `std::variant` is not a compatible replacement. |
| libcurl status `long` | 1 | `CURLINFO_RESPONSE_CODE` explicitly requires `long*`; a fixed-width integer would introduce a C ABI error. |
| Mutable stream-extraction destination | 1 | The `std::uint64_t*` output is written by `input >> *destination`; pointer-to-const is an analyzer false positive. |

The **verified** per-site outcome is **101 `CLEARED_VERIFIED` locations**
and **39 individually retained contracts/conditional design cases**.
Each remaining site was mapped back to its original `(path, full check
tag)` and recorded with the current line number and its original
source-review rationale in
`native-clang-tidy-issue-210-memory-ffi-safety-residual-20261120.csv`.
Count each source warning once; several warnings at the same statement
do not indicate independent memory defects.

## Verification and limits

The final-source native build and CTest suites all **passed**:
`dev-debug` **144/144**, `ci-fast` **144/144**, `ci-sanitize` (ASan/UBSan)
**144/144**, and `full-native-dev` (including messaging and Lease adapter
unit tests) **163/163**. Focused GCC ThreadSanitizer passed **95/95**.
The TSan build does not contain the optional messaging adapter, so its
result alone cannot certify that adapter. Google changed-line formatting
and `git diff --check` passed. Two independent read-only reviews of the
complete C++ WIP (correctness and Google/Jason Turner C++20) found no
source-proven new P0–P2 defect. No performance/throughput benchmark was
used to justify changing the three retained hot-path indices.

LLVM 21.1.8 `full-clang-tidy-report` with the full optional-messaging
Native closure exited **0 with zero parsing errors**. The last complete
report is retained in ignored
`out/verification/native-clang-tidy/issue-210/memory-ffi-final-full-report.log`
(SHA-256
`e0c59829bb2566a42ce246459d4382fc9059a09cb6ec28831cc879996e90fd4f`).
It emitted **3,428** project-owned warning occurrences at **929** unique
locations after the main remediation. Its final two residual byte-array
subscript diagnostics in
`matching-engine/src/partition_replay_coordinator.cpp` were then removed
with validated `std::array::at` accessors: SHA256 digest index `0..31` maps
to output indexes `0..63` of a 65-byte buffer. This was the **only**
subsequently modified translation unit. An identical-configuration,
full-check focused Clang-Tidy run of that current source exited 0 with
no errors and **only those two warnings removed** (no added warning),
retained as ignored
`memory-ffi-final-coordinator-focused-tidy.log` (SHA-256
`9ca8f67d18bd0e1c7558f06e3b977ec22a73a7d557c4d1e79db177fa13124cc1`).

The combined source-hashed inventory is retained as ignored
`out/verification/native-clang-tidy/issue-210/memory-ffi-composite-post-site-ledger.json`.
It contains **927** unique owned warning sites, compared with the
**1,028** source-aligned baseline: a **net reduction of 101 locations**
across all report-only categories. All 140 originally scoped memory/FFI
sites have explicit decisions, and the residual from those 14 check-tag
groups is exactly **39**. Do **not** claim that a full 3,426-occurrence
report was rerun after the last two changes: the final total is a
full-source snapshot plus one same-check focused translation-unit rescan,
whose source hash and report digest are recorded. The 140-site verdict is
source-aligned; historical warning text/line numbers are not blindly
subtracted from new source revisions.

`WarningsAsErrors`, `.clang-tidy` settings, external public Native APIs,
Kafka/FIX/protobuf format, and runtime/deployment configuration remain
unchanged. This batch does **not** implement the pending strict five-second
Lease/peer-clock design, does not prove libcurl callback OOM by injection,
and did not run complete-local `verifyAll`, Hosted CI, live Kafka brokers,
or Kubernetes/kind cluster operations. Keep ignored local diagnostic logs
separate from permanent regression-test infrastructure.
