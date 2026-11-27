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
