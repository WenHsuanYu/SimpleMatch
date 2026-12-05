# Issue #210: current-source, reviewed fix-it slice (2026-11-27)

Scope: Native Matching C++20 only. Baseline HEAD:
`7c9d76d12cf726ce17442c7bedaabfc92ccea630`, shared `master`
worktree. Policy owner: `docs/reference/native-static-analysis.md`.
The seven active check families and report-only CI policy are unchanged.

## Review before mutation

Eight source-clean translation units were selected for LLVM 21.1.8
`clang-tidy --export-fixes` analysis using the existing Debug compilation
database. Their pre-change SHA-256 identities are in
`out/verification/native-clang-tidy-issue210-fixit-20261127/source-before.sha256`.
The eight TU exports contain **528 emitted diagnostics** and **51 fixable
diagnostic occurrences**. These are per-TU emissions, not unique defects:
some warnings on included project headers recur across TUs. No generated
protobuf or third-party header was selected for mutation. The source-wide
2026-11-27 audit was already stale for the concurrent Native worktree and
was not treated as a current full-project baseline.

The reviewed automatic-fix dispositions were:

| Check / location | Disposition | Technical reason |
| --- | --- | --- |
| `misc-include-cleaner`, `src/input_offset_ledger.cpp` (4 fix-its) and `tests/input_offset_ledger_test.cpp` (1 fix-it) | **APPLY** | Add direct providers `<cstddef>`, `<cstdint>`, `<optional>`, and `input_sequence.hpp`; no statements, declarations, layouts or ownership change |
| `performance-unnecessary-value-param`, `readability-redundant-member-init` in the included Disruptor/Runtime headers | **DEFER** | Copy/move, lock/atomic initialization and concurrency contracts require case-by-case review; blanket header edits are not mechanical proof |
| `modernize-use-integer-sign-comparison` in Disruptor tests | **DEFER** | Signedness and boundary behavior warrant a focused test before changing the comparator |
| `cppcoreguidelines-pro-type-member-init` and `modernize-pass-by-value` in replay headers | **DEFER** | Header changes overlap ongoing recovery work; sentinel and move/copy semantics are not established by a fix-it |
| `misc-const-correctness` in allocation interception tests | **RETAIN** | Changing C-style allocator `void*` pointers to pointer-to-const violates the interception interface |
| `readability-convert-member-functions-to-static` in artifact loader | **DEFER** | Public method signature change is unnecessary for this batch |
| `misc-include-cleaner` proposing `nlohmann/json_fwd.hpp` beside `nlohmann/json.hpp`, or internal glibc `<bits/types/struct_rusage.h>` | **DEFER** | Extra forward header / nonportable implementation header requires explicit provider and portability review |
| Other standard header additions (artifact tests, benchmark) | **DEFER** | May be safe in a separate verified slice, but mixing them with noisy provider recommendations expands this batch |

The accepted fixes were applied **only after this review**, with the
configured `misc-include-cleaner` checker, `-line-filter` restricted to
each owned source file, and `-header-filter='^$'`. No report-wide or
multi-check `clang-tidy -fix` was executed. The tool also sorted an existing
test include block; the final reviewed diff remains include-only.

## Verification and source continuity

Before correction, `InputOffsetLedgerTest` was 6/6 PASS. No behavioral
change was specified, so no artificial RED test was added. Existing tests
remain the regression owners for ordered offsets, duplicate handling,
bounded backpressure, contiguous completion and commit watermark.

After the fix, the two selected files report **zero**
`misc-include-cleaner` diagnostics versus six before (five with fix-its;
the sixth was also resolved by directly including `<optional>`).
Rerunning all configured clang-tidy checks on the same two TUs gives
**9 -> 3 emitted diagnostics**, paired by full check ID and message with
**six removed and zero introduced**. The three remaining per-TU emissions
are an enum representation-size advisory (duplicated by inclusion in both
TUs) and one test literal advisory; they are not new.
Both changed source files compiled against current CMake flags, and the
relinked Native Debug run passed **186/186 CTests**. SHA-256 of the final
source is in `source-after.sha256`; the six other scanned TUs must retain
their original hashes. The changed include sections match the Google
`clang-format` output; no whole-project formatting was applied.

Sanitizer logs are retained alongside this report. Full ASan/UBSan build
completed. The first `ctest --parallel 2` had **185/186 PASS** because an
unrelated threaded Matching Driver workload failed closed with
`MATCHING_OWNERSHIP_LOST` after about five seconds. The scoped Ledger
sanitizer suite independently passed 6/6, and the Driver test passed on an
isolated serial rerun. A passing isolated rerun does not invalidate the
original concurrency/timing failure, and neither the Lease deadline nor
this test was weakened. A second, fully **serial** sanitizer CTest run
passed **186/186** (`san-serial-ctest.log`). Retain both parallel failure and
serial success in acceptance evidence; the result is schedule-sensitive.

The two run-owned standalone, non-CTest executables left by the previous
decoder-default investigation (`abi-probe`, `default-result-asan`) were
verified to have no CMake target references and deleted. Previous output
logs, ABI measurements, and the permanent
`MatchingCommandDecoderTest.DefaultResultRejectsAnAbsentCommand` regression
test remain. This batch added **no temporary source test or script**.

## Review and retrospective

Review standards: Google C++ formatting, self-sufficient direct includes,
minimal diff, no unrelated worktree edits, no new Fowler-style smell.
Review spec: Issue #210 remains a classification task and OPEN; this slice
does not assert that every advisory warning is correctable or safe, nor
change public ABI, FIX/Kafka bytes, Matching order, Lease fencing, or CI
policy. The rejected fix-it families need their own explicit contracts.
The author's two-axis Standards and Spec review found no P0/P1/P2 within the
two-file diff. Independently requested reviewers were unable to start and
timed out in the external agent environment; an independent review PASS
is **not** claimed.

The automation lesson is to filter fix-its by the replacement *destination*,
not merely the diagnostic's owning translation unit: an apparently harmless
test scan can propose edits inside shared concurrency/recovery headers.
Keep source hashes and the complete exported replacements before calling
`-fix`, inspect the actual resulting patch and rerun exact source-aligned
diagnostics and tests. Previous LLVM 21 range fix-its had produced invalid
C++ syntax, so checker availability alone is not approval. Do not promote
the source-stale global warning counts to current conclusions.


## Follow-up: complete 33-TU scan and scoped fix-its (2026-11-27)

This follow-up uses a different source state: local `master` HEAD
`db6356b62966c6f723cf23306dcbd1f5946cedf4` before this batch.
LLVM clang-tidy 21.1.8 scanned **all 33 tracked handwritten C++
translation units** using the full messaging compilation database.
It found **3,929 owned warning emissions**, **1,151 unique
(file, line, column, combined check-tag) sites**, and **36 combined check
labels**. There were **zero Clang parsing errors**, and the source
fingerprint was unchanged during the scan. Those numbers are not
comparable to the historical 28/31-TU or earlier HEAD reports without
accounting for changes to source and TU coverage.

The complete current input, per-check summaries, exact source hashes,
read-only YAML replacement previews, and applied-fix logs are under
`out/verification/clang-tidy-210-next-20261127/`. The compilation
database retains C++20 and the optional Kafka/messaging targets. All
seven approved positive check families remain enabled. The Google
leading-return exception and report-only policy are unchanged.

**Per-check disposition:** `APPLIED` identifies reviewed mechanical
changes at the named sites. `PARTIAL` leaves other sites unresolved.
`REVIEW` and `DEFER` mean the remaining sites have **not** been
adjudicated as true positives or false positives. `RETAIN` marks a
source-specific intent or ABI reason not to automate, **not** a blanket
false-positive ruling. Examples are exact pre-fix source locations.

| Check | Sites before | Example | Disposition | Reason |
| --- | ---: | --- | --- | --- |
| `cppcoreguidelines-avoid-magic-numbers,readability-magic-numbers` | 459 | `include/simplematch/matching/core/deterministic_matching_core.hpp:16` | REVIEW | Protocol/benchmark literals require named-domain-contract review, not blind replacement |
| `misc-include-cleaner` | 326 | `src/rdkafka_runtime_adapter.cpp:187` | PARTIAL | Only reviewed direct standard providers applied; transitive/vendor and libc providers unresolved |
| `misc-non-private-member-variables-in-classes` | 134 | `include/simplematch/matching/core/deterministic_matching_core.hpp:16` | DEFER | Public record fields are part of value/ABI model; encapsulation needs callers audit |
| `readability-function-cognitive-complexity` | 59 | `tests/matching_memory_envelope_test.cpp:290` | DEFER | Macro-expanded GTest and driver control flow require a design seam, not auto-fix |
| `performance-enum-size` | 27 | `include/simplematch/matching/runtime/input_offset_ledger.hpp:13` | DEFER | Changing enum representation can change ABI, layout and protocol size |
| `readability-redundant-member-init` | 23 | `include/simplematch/matching/disruptor/disruptor.hpp:111` | DEFER | Atomic state and explicit sentinel initialization need construction proof |
| `cppcoreguidelines-special-member-functions` | 19 | `include/simplematch/matching/core/deterministic_matching_core.hpp:223` | DEFER | Copy/move/destructor ownership and RAII invariants need manual review |
| `performance-unnecessary-value-param` | 17 | `include/simplematch/matching/disruptor/disruptor.hpp:621` | DEFER | Parameter ownership/ABI and hot-path copy changes need call-site review |
| `cppcoreguidelines-avoid-const-or-ref-data-members` | 12 | `include/simplematch/matching/disruptor/disruptor.hpp:522` | DEFER | Borrowed references and lifetime model cannot be auto-rewritten |
| `cppcoreguidelines-owning-memory` | 10 | `tests/matching_messaging_adapter_test.cpp:673` | REVIEW | Raw pointers include test-side instrumentation and vendor/API handoff |
| `cppcoreguidelines-no-malloc` | 8 | `tests/matching_core_allocation_test.cpp:36` | RETAIN | Allocation-interception tests intentionally exercise C allocation APIs |
| `misc-const-correctness` | 6 | `src/rdkafka_runtime_adapter.cpp:194` | REVIEW | FFI callbacks and mutable aliases may change overload/ownership semantics |
| `cppcoreguidelines-pro-type-member-init` | 5 | `include/simplematch/matching/runtime/partition_replay_coordinator.hpp:56` | DEFER | Sentinel and atomic default state require construction guarantees |
| `readability-convert-member-functions-to-static` | 5 | `src/matching_partition_runtime_driver.cpp:238` | DEFER | Public callback/member interface change needs caller and ABI review |
| `misc-use-internal-linkage` | 3 | `src/rdkafka_runtime_adapter.cpp:382` | REVIEW | Internal helper linkage needs symbol/export and caller inventory |
| `readability-identifier-length` | 3 | `src/rdkafka_runtime_adapter.cpp:504` | REVIEW | Lexical rename needs meaning and review, no runtime fix benefit |
| `cppcoreguidelines-pro-type-union-access` | 3 | `tests/matching_memory_envelope_test.cpp:118` | REVIEW | Platform C union access must preserve ABI and active-member usage |
| `cppcoreguidelines-avoid-non-const-global-variables` | 3 | `tests/matching_core_allocation_test.cpp:26` | RETAIN | Test allocation-hook global counters intentionally mutable |
| `cppcoreguidelines-pro-bounds-constant-array-index` | 3 | `tests/matching_partition_runtime_driver_test.cpp:1676` | REVIEW | Test array indexing requires actual bound and expectation proof |
| `cppcoreguidelines-avoid-c-arrays,modernize-avoid-c-arrays` | 2 | `include/simplematch/matching/disruptor/disruptor.hpp:216` | DEFER | Fixed-capacity Ring representation and storage layout are contractual |
| `clang-analyzer-optin.performance.Padding` | 2 | `include/simplematch/matching/runtime/matching_runtime.hpp:55` | DEFER | Padding changes can worsen SPSC false-sharing/cache behavior |
| `readability-avoid-nested-conditional-operator` | 2 | `src/rdkafka_runtime_adapter.cpp:559` | REVIEW | Expression order in Kafka transport must be preserved manually |
| `readability-math-missing-parentheses` | 2 | `src/partition_ownership_permit.cpp:30` | APPLIED | Two built-in arithmetic groups reviewed as value-preserving |
| `modernize-use-designated-initializers` | 2 | `src/partition_ownership_permit.cpp:93` | DEFER | Aggregate order/defaults and C++ object compatibility require review |
| `modernize-return-braced-init-list` | 2 | `tests/matching_partition_runtime_driver_test.cpp:87` | APPLIED | Two test-only helper returns preserve the same constructor arguments |
| `google-runtime-int` | 2 | `src/kubernetes_lease_ownership_adapter.cpp:128` | DEFER | POSIX/C callback ABI types must not change solely for style |
| `performance-move-const-arg` | 2 | `src/matching_runtime.cpp:47` | DEFER | CoreCommand move/copy future semantics and hot path require review |
| `modernize-use-integer-sign-comparison` | 2 | `src/partition_replay_coordinator.cpp:436` | DEFER | Negative and overflow boundary comparisons need targeted tests |
| `modernize-pass-by-value` | 1 | `include/simplematch/matching/runtime/partition_replay_coordinator.hpp:417` | DEFER | Ownership/lifetime changes at recovery interface require review |
| `cppcoreguidelines-pro-type-const-cast` | 1 | `src/rdkafka_runtime_adapter.cpp:553` | RETAIN | Vendor librdkafka API expects mutable pointer under copy contract |
| `readability-ambiguous-smartptr-reset-call` | 1 | `src/kubernetes_lease_ownership_adapter.cpp:560` | RETAIN | Pointee reset is distinct from releasing the owning unique_ptr |
| `readability-inconsistent-declaration-parameter-name` | 1 | `include/simplematch/matching/core/deterministic_matching_core.hpp:115` | REVIEW | Header/definition names can be aligned only with API owner review |
| `cppcoreguidelines-missing-std-forward` | 1 | `src/partition_recovery.cpp:53` | DEFER | Forwarding-reference value-category semantics need caller proof |
| `cppcoreguidelines-pro-type-reinterpret-cast` | 1 | `src/partition_replay_coordinator.cpp:72` | DEFER | Binary/buffer layout and lifetime require explicit C++ object proof |
| `readability-make-member-function-const` | 1 | `src/matching_runtime_supervisor.cpp:522` | REVIEW | Method cv-qualification can affect callback type and overloads |
| `google-build-using-namespace` | 1 | `tests/matching_capacity_benchmark.cpp:498` | REVIEW | Benchmark-only namespace scope should be narrowed deliberately |

The preview identified six applicable replacement-bearing diagnostics:
two arithmetic-parentheses fixes, two test-helper braced-return fixes,
and two missing direct include fixes. Adding `<optional>` also resolves
its related `std::nullopt` provider warning. All replacements target
five owned `.cpp` files; none targets a generated, vendor or shared
header. No public declaration, allocation, lock, protocol bytes, or
ownership API is changed.

For this behavior-neutral batch, the selected analyzer warnings are the
RED evidence, and zero remaining selected warnings plus pre-existing
public CTest cases are the GREEN evidence. New tests solely for lint
syntax would not provide an independent behavioral regression contract.
The direct-include test file has **11 -> 8** `misc-include-cleaner`
warnings; the other eight require separate provider review. Compiler
and CTest results remain separate from the advisory lint result.

The five files changed by this follow-up match the expected source hash
delta exactly. Changed-line Google clang-format and `git diff --check`
passed. A source-aligned Debug build and a focused **87/87 CTest** passed.
The complete Debug suite had **213 PASS, 2 SKIP, 0 FAIL**. The complete
ASan/UBSan suite also had **213 PASS, 2 SKIP, 0 FAIL**. The two skips are
the unchanged isolated Kafka Broker fixture tests. These local results
are not Kafka Broker certification, TSan, `verifyAll`, or Hosted CI.
See `debug-full-ctest.log`, `san-full-ctest.log`, and `after-focused/`
under this follow-up's ignored evidence directory.

The first narrow `-fix` attempt used a newly configured, unbuilt CMake
directory. Three test TUs could not find the generated protobuf header,
so clang-tidy applied **no fixes** to those TUs. The successful retry
used the previously checked complete compilation database. No
`-fix-errors` option was used. This demonstrates why source flags and
generated include availability must both pass the fix-it preflight.
No temporary source test or script was added. The prior standalone
`abi-probe` and `default-result-asan` executables remain absent.

## Next batch: 33-TU source-aligned include hygiene (2026-11-27)

This is a new complete scan and fix batch, **not** a continuation of the
1,151-site baseline above. Before this batch, local `master` HEAD was
`8460b60bebfbe6583b8cb88dfbf7316835fdd7a9`; no Native C++ file had
uncommitted changes. LLVM 21.1.8 and the complete messaging compilation
database matched **33/33 Git-tracked handwritten TUs** with exactly three
generated `.pb.cc` entries excluded. The analyzer completed with zero
Clang parsing errors, and the source hashes were stable during each scan.

The **before** scan yielded **1,144 unique**
`(relative path, line, column, full combined check tag)` sites, **3,922
owned warning emissions**, and **34 complete tag combinations**. The
**after** scan yielded **922 unique sites**, **3,700 emissions**, and
the same **34 tag combinations**. That is a measured reduction of
**222 unique sites (19.4%)**, not an estimate from the number of fix-its.
`misc-include-cleaner` decreased **323 -> 101** and all other check
counts remained unchanged. A multiset comparison of source, full check
tag, and diagnostic message (ignoring line movement from added includes)
found **zero newly introduced warning signatures/sites**.

The mechanical RED was the pre-fix `misc-include-cleaner` diagnostic at
each selected source location. Ten test and six production TUs were
chosen after inspecting actual LLVM `--export-fixes` replacement targets.
In those **16 TUs**, **89 replacement-bearing diagnostics** proposed
portable additive includes, **15** proposed unsafe or undesirable edits,
and **138** had no fix-it. The 15 excluded cases included removed
includes, internal `<bits/chrono.h>`, and redundant
`<nlohmann/json_fwd.hpp>`. All approved edits used per-file diagnostic
line filters, `-header-filter='^$'`, and
`-checks=-*,misc-include-cleaner`. `clang-tidy -fix` successfully applied
**89 replacements** to exactly **16 owned `.cpp` files**. The reviewed
diff changes only include directives and their ordering: no statement,
type, ABI, allocation path, generated code, shared header, or external
contract changed. No temporary test was introduced for this compile
hygiene-only change.

Verification on the fixed source: changed-line Google clang-format and
`git diff --check` PASS; source-hash change set exactly matches the
16 approved files; Debug build PASS; focused core/decoder/artifact CTest
**25/25 PASS**; complete Debug and ASan/UBSan CTest each **213 PASS,
2 SKIP, 0 FAIL**. The two skips were the unchanged real Kafka Broker
fixture tests. This evidence does not establish TSan, external Broker,
`verifyAll`, Hosted CI, or deployed Kubernetes acceptance. The earlier
temporary `abi-probe` and `default-result-asan` binaries are still absent;
there are no new temporary test source files.

Ignored full evidence is at
`out/verification/clang-tidy-210-bulk-20261127/`: `before-tidy.log`,
`after-tidy.log`, `before-sites.csv`, `after-sites.csv`,
`final-summary.json`, `fixit-disposition.csv`, reviewed line filters,
applied-fix logs, source manifests, and test results. A durable
34-check residual classification, including representative current
source lines and explicit per-site unverified status, is in
[`native-clang-tidy-issue-210-remaining-20261127-checks.csv`](native-clang-tidy-issue-210-remaining-20261127-checks.csv).
The risk-ranked large-scale follow-up program is in
[`native-clang-tidy-issue-210-remediation-20261127.md`](../../plans/archive/native-clang-tidy-issue-210-remediation-20261127.md).
Issue #210 remains OPEN: category-level triage is not a final
true-positive/false-positive adjudication of all 922 sites, and the
report-only policy remains unchanged.

### Retrospective and next guardrails

- **Measurement:** The previous 1,151-site historical baseline was not the
  current 1,144-site RED baseline. Complete TU coverage, immutable source
  hashes and the identical analyzer version were necessary before
  attributing any reduction. Added include lines move later warnings;
  comparison by line number alone would incorrectly report new defects.
- **Safe automation:** Reviewing actual replacement destinations excluded
  15 risky fix-it suggestions from the 16-TU sample. The 89 approved
  insertions resolved 222 unique warnings because a direct include can
  satisfy multiple uses. Fix-it counts cannot substitute for a post-fix
  full-source warning count.
- **Test economy:** The existing public Native test suite is sufficient for
  include-only changes. There was no value in retaining an extra test for
  the presence of a header. No test source, temporary script or fixture
  was added to the repository.
- **Next improvement:** A future enhancement to the existing
  `tools/native/clang_tidy_ci.py` coverage helper could validate replacement
  targets and calculate normalized before/after signatures automatically.
  This batch did not change that tool or the advisory CI policy.
