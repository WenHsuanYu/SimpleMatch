# Native clang-tidy: three C++20 checks, source-by-source review

Date: 2026-11-20. Scope: `modernize-use-designated-initializers`,
`misc-const-correctness`, and `modernize-use-ranges` only. Owner: Native
Matching. Status: local source review and bounded remediation; not Hosted CI
or `verifyAll` acceptance.

## Source identity and decision standard

The preceding source baseline is `aba05e7dd475a007fa48af2be59544e2ff430ef8`
on `master`, with a clean worktree. The archived, source-pinned initial
inventory is `native-clang-tidy-issue-210-current-20261120-sites.csv`,
which enumerates **58 designated-initializer**, **23 const-correctness**
and **15 ranges** warnings. That file remains the historical input, not a
live final-worktree inventory. Every one of its 96 target records has a
source-specific disposition in
`native-clang-tidy-issue-210-three-check-decisions-20261120.csv`.

Before any C++ edits, read `/simplematch/AGENTS.md`, the development
workflow and Native static-analysis contract, and apply the relevant
code-review and C++20 design heuristics. Modernization here follows a
Google-formatted, Jason Turner-style preference for explicit invariants,
`const` by default when meaningful, named aggregate members, and C++20
ranges where their iterator contract is demonstrably identical. This is
not a mandate to change valid ABI, command/event representation, hot-path
ownership, or low-level C interfaces for a numerical lint score.

The acceptance criteria were: preserve existing public interfaces, every
aggregate member's original expression/evaluation order/default, the
source's move/copy semantics, publication order, lease identity and
`std::scoped_lock` release scopes; preserve ranges return value and
container/iterator behavior; maintain existing tests; and record justified
exceptions rather than inserting unsafe `const_cast` or suppression rules.

## Individually reviewed findings

| Check | Previous sites | Changes made | Retained with reason |
| --- | ---: | ---: | ---: |
| `modernize-use-designated-initializers` | 58 | 58 | 0 |
| `misc-const-correctness` | 23 | 20 | 3 |
| `modernize-use-ranges` | 15 | 15 | 0 |
| **Total** | **96** | **93** | **3** |

### C++20 designated aggregate member initializers

All 58 original sites were individually matched to C++20 aggregate member
declarations and to the exact current LLVM 21.1.8
`modernize-use-designated-initializers` fix-it suggestions. The final
generation was **source-revalidated after other edits**; each replacement
was an additive `.member =` label with zero-byte deletion, no conflicting
offsets and the original source SHA-256 checked before application.

The sites span deterministic core command/new/cancel payloads and resting
orders; the input offset ledger; Lease observations and holder identity;
artifact decisions; command decode result/metadata; event encoder records;
runtime configuration, pinned identities, replay and Kafka assignments;
partition recovery and replay states; Disruptor frame input/output; Kafka
callback completion records; and the Linux-only `rlimit` test fixture.
The `rlimit` conversion uses its two POSIX-declared fields, `.rlim_cur`
and `.rlim_max`, inside its existing Linux-specific test path; it does not
alter a C interface or structure layout.

Important protected semantics: the 24 `RuntimeConfiguration` expressions
retain their original ordering, including environment reads; a core order's
unused alternate payload remains explicitly default-initialized; sequence
advances such as `arrival_sequence_++` and `next_publication_id_++` execute
once; `std::move(command)` and `std::move(value)` remain exactly where they
were; and the replay coordinator's `processed` flags, nested identities,
empty acknowledged-index set and schema-version values retain their
original values. The source contains no new aggregate constructors,
member-visibility changes, layout changes or serialization changes.

### Const-correctness

Twenty cases accept a narrow **top-level `const` qualification**: six
scoped-lock guards in the Disruptor implementation and runtime tests;
two OpenSSL `unique_ptr<EVP_MD_CTX>` owner handles, whose `get()` still
returns a mutable EVP pointee and whose deleter is unchanged; three local
objects in `matching_main` (input stream, runtime configuration and PVC
baseline metadata store); six immutable `Sequence`/ring instances and one
read-only loop boolean in Disruptor tests; and two read-only runtime/core
instances in memory/capacity tests. Const RAII guards still lock on
construction and unlock at the same lexical destructor boundary. The
`std::ifstream` still reads through its mutable stream buffer; the PVC
store exposes only required const operations. No production public method
signature or ownership mechanism was modified.

Three analyzer advisories are deliberately **retained**:

- `matching_core_allocation_test.cpp` (two sites): the allocation shim
  returns `void*` to model C/C++ allocations. The warning requests a
  pointer-to-`const`, which would no longer satisfy the public allocation
  interface. `void* const` would constrain only the local pointer value,
  not its pointee, and would not satisfy the warning. A `const_cast` would
  be a reduction in type safety, not a genuine solution.
- `rdkafka_runtime_adapter.cpp` (one site): the `expected` argument to
  `std::atomic<DeliveryContext*>::compare_exchange_strong` is a mutable
  pointer *reference*: on CAS failure, the atomic operation must write the
  observed value back to it. Converting the pointee to `const` changes the
  pointer type and breaks the atomic contract. Neither an unsafe cast nor
  suppression is introduced to hide this check.

These are three individual reviewed `KEEP` dispositions, not three
unexamined warnings or a generalized exemption for the check.

### C++20 range algorithms

All 15 prior sites were individually reviewed for range value category,
container and iterator type, predicate/comparator, allocation behavior,
and return-value use. The conversions include `std::ranges::any_of`
over an owned vector of const pointers; `std::ranges::all_of` on
ASCII-validated string views; `std::ranges::find_if` over lvalue vectors
and deques; and the CPU-affinity parser's
`std::ranges::sort`/`std::ranges::unique`. The latter returns a borrowed
subrange rather than the iterator yielded by `std::unique`, so the call
explicitly takes `.begin()` before `vector::erase()`. No temporary range,
projection, comparator or iterator lifetime is introduced. Matching-core
hot-path searches preserve the existing linear complexity and order; an
end-to-end performance improvement is **not** claimed without measurement.

Because an earlier source-current LLVM fix-it produced invalid trailing
commas when converting a ranges algorithm, no broad `clang-tidy -fix` was
used. The exact additive designated-initializer replacements were
source-hash checked; ranges and const edits were reviewed as concrete
C++20 source changes, followed by Google changed-line formatting.

## Source-aligned static-analysis verdict

After all modifications and Google changed-line formatting, LLVM 21.1.8
`cmake --build --preset full-clang-tidy-report --parallel 2` **exited 0**
with **zero parsing errors**. The complete report includes the optional
Kafka/messaging adapter and the project-owned headers; its retained
ignored file is
`out/verification/native-clang-tidy/issue-210/next-three-post-full-report.log`
(SHA-256:
`6802131cf4d5cc8e8217153340ca10e0206f5227f0847fa7762319726a7b9332`).
The source-hashed diagnostic ledger is retained next to that report as
`next-three-post-site-ledger.json`.

| Complete check tag | Previous exact sites | Current exact sites |
| --- | ---: | ---: |
| `modernize-use-designated-initializers` | 58 | **0** |
| `misc-const-correctness` | 23 | **3** |
| `modernize-use-ranges` | 15 | **0** |
| **Three-check total** | **96** | **3** |

The three outstanding positions are recorded with current line numbers
and exact contract reasons in
`native-clang-tidy-issue-210-three-check-residual-20261120.csv`:
`rdkafka_runtime_adapter.cpp:388` and
`matching_core_allocation_test.cpp:36,53`. Every one of the other 93
original sites is marked `CLEARED_VERIFIED` in the 96-row decisions CSV.
The unchanged analyzer rule still reports these three; neither a checker
exclusion nor a false corrective cast was added.

Across **all** report-only Clang-Tidy categories, owned emitted warning
occurrences decreased **3,678 -> 3,544**. Deduplicated exact
`(relative path, line, complete check tag)` sites decreased
**1,122 -> 1,028** (net **-94**). The difference between 93 targeted
cleared sites and 94 net cross-category sites reflects the remaining
source-line/diagnostic changes, not a claim of 94 new behavioral fixes.
The earlier inventory remains an immutable historical snapshot, not a
refreshed current-source CSV. The new source-hashed post-report ledger
provides the complete authoritative diagnostic count for this worktree.

## Validation and remaining work

The source-aligned native configure/build/CTest closure **passed** for all
four presets: `dev-debug` **144/144**, `ci-fast` **144/144**, `ci-sanitize`
(ASan/UBSan) **144/144**, and `full-native-dev` **163/163**. Focused GCC
ThreadSanitizer also passed **95/95**. The TSan build excludes optional
messaging; `full-native-dev` covers the C++ Kafka/Lease adapter unit tests.
`git clang-format --diff HEAD -- <changed C++ files>` showed no remaining
Google changed-line differences, and `git diff --check` passed. Two
independent read-only source reviews (correctness and Standards/Jason
Turner/Google C++20) found no newly introduced source-proven P0–P2 issue.

`WarningsAsErrors`, `.clang-tidy` rules, external APIs, event/command
serialization and test runtime/deployment configuration are unchanged.
No `verifyAll`, Hosted CI, Kubernetes/kind cluster or Kafka integration
deployment was executed for this syntax-level remediation. The independent
strict Lease five-second/cross-node clock design remains **unimplemented**
and is not validated by these tests. Nor does this batch prove
matching-engine throughput equivalence under production load; it preserves
source-level algorithms and is limited to the above regression evidence.
