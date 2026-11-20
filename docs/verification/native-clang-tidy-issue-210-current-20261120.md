# Issue 210: current-source Native clang-tidy remediation and triage

Date: 2026-11-20. Status: **local review and source-scoped remediation**;
the report-only analyzer is not a passing blocking CI gate, and this work is
not `verifyAll` or Hosted CI acceptance.

## Scope and baseline

The reference commit before these edits is
`06a7f6fd85ca6216e0626aaea8ee42e13172176e`. LLVM clang-tidy 21.1.8
completed `cmake --build --preset full-clang-tidy-report --parallel 2` with
zero parser errors. Its retained ignored log is
`out/verification/native-clang-tidy/issue-210/head-06a7f6fd-full-report.log`
(SHA-256
`faa600e5175016cc4813fbdae47da56863d7121e444b5efb7938abc158930c5e`).
The scan emitted **3,812** project-owned warning occurrences corresponding
to **1,236** unique `(relative path, line, entire check tag)` sites in **44**
source/header/test files, across **42** complete check-tag values. Repeated
warnings for the same project header across several translation units are
counted as one unique location. This differs from older baselines that used
different source versions or diagnostic identities; no historic count is
subtracted or conflated with this baseline.

The source-pinned prechange inventory and per-file SHA-256 hashes are kept in
the ignored `out/verification/native-clang-tidy/issue-210/` directory. The
file-specific `-export-fixes` YAML was generated against the **current**
source before each remediation slice. Never reapply historical byte offsets
to a newer revision or enable a report-wide `-fix` pass.

### Verified residual inventory

The full source-aligned post-remediation scan exited 0 with zero Clang
errors, emitting **3,678** warning occurrences at **1,123** unique sites.
Its ignored log is
`out/verification/native-clang-tidy/issue-210/head-06a7f6fd-post-bulk-full-report.log`
(SHA-256
`7891e27e77d11ed9f48acfc973cc6d1540c4be25bc58b38876b5aafa1b549f7c`).
One existing `-Wunused-result` warning was then fixed in the
`MatchingRuntimeObservationTest` invalid-identity exception assertion using
a `static_cast<void>` that retains the call and exception semantics. The
same-config, full-check focused analyzer reran this **only subsequently
changed translation unit** with no errors and no `-Wunused-result` warning;
its remaining own-file diagnostic identities matched the full report.
The combined, source-hashed **final inventory contains 1,122 unique sites**
across the same **44 files and 37 remaining check tags**, a **net reduction
of 114 sites** against 1,236. Do not reinterpret the 3,678 full-scan emitted
occurrences as an independently rerun raw count after the last test-only
change. The final composite ledger, including both source-aligned report
digests and per-file hashes, is retained as
`out/verification/native-clang-tidy/issue-210/head-06a7f6fd-post-bulk-composite-ledger.json`.

| Complete check tag | Before | Remaining | Net change |
| --- | ---: | ---: | ---: |
| `modernize-use-designated-initializers` | 125 | 58 | -67 |
| `misc-const-correctness` | 58 | 23 | -35 |
| `readability-math-missing-parentheses` | 16 | 0 | -16 |
| `readability-named-parameter` | 4 | 0 | -4 |
| `modernize-use-ranges` | 19 | 15 | -4 |
| `readability-use-anyofallof` | 2 | 0 | -2 |
| `readability-simplify-boolean-expr` | 2 | 0 | -2 |
| `modernize-use-nodiscard` | 1 | 0 | -1 |

The location-based ledger also reports magic numbers **305 -> 312**,
pointer-arithmetic **20 -> 29**, and include-cleaner **298 -> 299**.
Designated initializers and Google formatting moved previously co-located
constants/pointers to separate lines, so a changed location count is not by
itself evidence of newly introduced behavior or new true positives. These
remaining warnings must still be assessed individually. Never derive a
completed-fix count by summing check deltas without accounting for such
layout/diagnostic identity changes.

## Implemented bounded C++20 cleanup

The change was deliberately confined to reviewed source and test sites,
not a blanket normalization of public ABI or protocol representation.

1. **Test-only C++20 designated initializers.** Source-current fix-its added
   named aggregate members to test call sites across eleven test files. The
   order, values and intentionally default-initialized members remain
   unchanged; the `rlimit` libc aggregate was explicitly excluded. These
   initializers improve readability of the pinned identities, Kafka record
   coordinates and test expectations without changing the aggregate type.
2. **Local const-correctness and lexical RAII guards.** Qualify test-only
   immutable encoder, loader and PVC metadata store instances as `const`.
   Add `const` to explicitly scoped `std::scoped_lock` variables in the
   Supervisor/Permit, where the constructors and lexical destructors continue
   to acquire and release precisely the same mutexes. No Kafka I/O happens
   under an additional or longer-held lock.
3. **Side-effect-free C++20 algorithms.** Canonical 64-character lowercase
   SHA-256 checks now use `std::ranges::all_of` in Artifact validation,
   Coordinator and the Kafka fixture; the size guard and unsigned-character
   predicate are identical. Benchmark sorting and max latency use
   `std::ranges::sort` / `std::ranges::max_element` on the same containers;
   the test encoder's erase-remove whitespace filter uses `std::erase_if`
   with unchanged predicate and byte order.
4. **Explicit, unchanged arithmetic and API annotations.** Group existing
   built-in integer multiplication-before-addition in Kubernetes timestamp
   parsing and capacity/memory test expectations. Label unused callback
   parameters with comments, without changing C/POSIX calling conventions;
   apply a test-only `[[nodiscard]]` to the bool-returning async mock method.
   An already `[[nodiscard]]`-annotated observation encoder used inside
   `EXPECT_THROW` now explicitly discards its return value while preserving
   the negative-path exception assertion.

An important **negative tool experiment**: fresh LLVM `modernize-use-ranges`
fix-its generated `std::ranges::sort(sorted,)` and
`std::ranges::max_element(latencies,)`. The initial full Native compile
rejected both trailing commas. They were inspected and corrected to valid
C++20 overloads, then the source-aligned build passed. The incident is
evidence that even a small current-source clang-tidy fix-it is a proposal,
not proof of syntactic or semantic safety. Other edits were bounded after
reviewing exact source offsets, never blind shared-header mutation.

## Residual warning classification policy

The companion current-source site ledger routes every remaining diagnostic
by its complete check tag to a provisional workstream. This is a **coverage
and prioritization classification**, not a claim that every site has been
manually proven true positive, false positive or safely fixable. Each
unreviewed row retains explicit `NOT_REVIEWED` source-specific status and
`UNDETERMINED` true-positive/false-positive judgment.

The complete, reviewed-for-coverage ledger is
`docs/verification/native-clang-tidy-issue-210-current-20261120-sites.csv`
with **1,122 rows**. The six provisional workstreams cover every site:

| Workstream | Remaining | Priority of source-specific review |
| --- | ---: | --- |
| Domain/protocol constants | 312 | Medium; name only meaningful invariants, preserve protocol identities |
| Header/include ownership | 299 | Medium; verify direct header providers and conflicts |
| ABI, object ownership and layout | 223 | High; preserve public contracts, atomics and sentinel semantics |
| Memory, FFI and object safety | 140 | High; examine bounds, C adapters, explicit instrumentation |
| Narrow C++20 modernization/style | 105 | Low initially; inspect overloads, moves and hot paths per site |
| Architecture and performance | 43 | Medium; require design/profile evidence rather than cosmetic rewriting |

| Workstream | Examples of check families | Treatment |
| --- | --- | --- |
| Protocol/domain constants | `cppcoreguidelines-avoid-magic-numbers`, `readability-magic-numbers` | Review trading-day, partition, FIX/Kafka, protobuf, benchmark and legitimate domain constants with owning contract and tests. No whole-family replacement. |
| Header/include ownership | `misc-include-cleaner` | Confirm direct provider of each standard, generated protobuf, nlohmann, OpenSSL, librdkafka and first-party symbol; resolve duplicate header insertion offsets deliberately. |
| ABI/ownership/data-model | `misc-non-private-member-variables-in-classes`, `performance-enum-size`, `cppcoreguidelines-special-member-functions`, `cppcoreguidelines-avoid-const-or-ref-data-members`, `readability-redundant-member-init` | Review aggregates, object layout, actual ownership, atomics and explicitly initialized sentinels; no broad visibility/layout/move changes. |
| Memory, concurrency and FFI safety | `cppcoreguidelines-pro-bounds-*`, `cppcoreguidelines-no-malloc`, `cppcoreguidelines-owning-memory`, C arrays, casts, varargs | Distinguish necessary C ABI adapters/allocation-test instrumentation from unsafe operations. Require public boundary tests and strict lifetime/lock analysis. |
| Module complexity and performance | `readability-function-cognitive-complexity`, `clang-analyzer-optin.performance.Padding`, `performance-unnecessary-value-param` | Decide on module boundaries, profiling/measurement, API and hot-path copies before changing structure. |
| Remaining bounded C++20/style | `modernize-use-designated-initializers`, `modernize-use-ranges`, `misc-const-correctness`, narrow readability/Google warnings | Review by exact translation unit and replacement operation; verify overload selection, mutation, move elision, reference stability, source Google format, and focused CTest. |

`modernize-use-trailing-return-type` remains deliberately excluded by the
existing Google leading-return policy, not silently fixed or suppressed.
Do not enable a new blocking gate or change checker severity/approval policy
through this source cleanup. The remaining-site ledger is a triage record,
not a green checkmark for all source files.

## Validation and follow-up

Source-aligned native CMake builds and CTest completed successfully across
`dev-debug` **144/144**, `ci-fast` **144/144**, `ci-sanitize` **144/144** and
`full-native-dev` **163/163**. A focused GCC ThreadSanitizer test run passed
**95/95** concurrency tests. The TSan build excludes the optional messaging
adapter; `full-native-dev` provides its direct source-aligned Lease-adapter
test coverage. Google changed-line formatting and `git diff --check` are
verified separately. Neither a performance benchmark nor a deployed
Kubernetes/Kafka exclusivity certification was run for this style-only batch.

The still-open Lease correctness design is intentionally separate from these
syntactic lint improvements:
`docs/plans/matching-lease-deadline-and-clock-safety-20261120.md` specifies
the five-second admission boundary, monotonic watchdog, clock-offset-safe
takeover proposal, missing cross-node fencing guarantees, and future public
RED tests. It is **design only** and does not close ADR 0010's unfinished
execution proof or Issue 210's outstanding source classification work.

**Later follow-up (same date):** The 1,122-site catalog and results above
are immutable evidence for the worktree before the next dedicated three-check
cleanup. See `native-clang-tidy-issue-210-three-check-review-20261120.md`
and its 96-row decisions CSV for the source-aligned follow-up covering all
58 designated initializers, 23 const-correctness advisories, and 15 ranges
diagnostics. Do not treat this earlier CSV as a refreshed post-follow-up
inventory.
