# Issue #210: fail-closed Native command decode result

Date: 2026-11-27. Baseline: `7c9d76d12cf726ce17442c7bedaabfc92ccea630`.
This is one source-scoped correction within the existing LLVM 21.1.8
report-only policy. It does not complete Issue #210's remaining advisory
classification or change the enabled checks.

## Defect and correction

`MatchingCommandDecodeResult::error` was not initialized at declaration.
For `MatchingCommandDecodeResult decoded{}`, C++ aggregate value-initialization
made `error == kNone`, so `decoded.accepted()` incorrectly returned `true`
even though no decoding occurred. Bare default-initialization also left the
enum indeterminate. This was a latent invalid-default contract; the existing
production `decode()` return paths explicitly populate `.error`, and there is
no evidence that a current production caller triggered this failure.

The result now defaults to `MatchingCommandDecodeError::kInvalidPayload`.
The correction preserves the aggregate interface, explicit decoder return
values, default successful decoding semantics, protocol bytes, core command
layout, allocations and concurrency. A public-interface test verifies that a
default result is rejected. Only the decoder header and its existing test
source were changed.

## Actual source-aligned evidence

Run-owned artifacts are in
`out/verification/clang-tidy-210-slice-20261127-1602/`:

- `review.patch` and `final-source.sha256` pin the two changed files.
- `red-ctest.log`: the new `DefaultResultRejectsAnAbsentCommand` test failed
  at both assertions before the source fix: `error` was `kNone` and
  `accepted()` was `true`.
- `green-focused-ctest.log`: all decoder-focused tests passed after the fix.
- `full-build.log` and `full-ctest.log`: isolated non-messaging Native Debug
  build succeeded and **183/183 CTests passed**. This is the source snapshot
  compiled for that run; the shared worktree also has unrelated live WIP.
- `matching_command_decoder.cpp.before.log` and
  `decoder-after-full-tidy.log`: identical LLVM 21.1.8 full-check analysis of
  the selected TU shows the header's
  `cppcoreguidelines-pro-type-member-init` warning removed (one to zero);
  the header's other four advisory warnings remained. No analyzer error.
- `abi-before.txt` and `abi-after.txt`: the result's `sizeof` (504),
  `alignof` (8), offsets of `error`/`command`/`metadata` (0/8/456), and
  `sizeof(CoreCommand)` (448) are identical. Changed-line clang-format and
  `git diff --check` pass.

The additional isolated `default-result-asan` harness passed with
ASan/UBSan instrumenting the public default-result check; its linked Native
library was compiled without sanitizer instrumentation, so this is only a
focused check. A full sanitizer build was attempted (`san-build.log`) and
failed in unrelated concurrently modified
`matching_partition_runtime_driver.cpp:56`, where the existing
`ThreadedRecoveryStep` lambda cannot convert to its required `std::function`
return type. Therefore a complete ASan/UBSan CTest PASS is **not** claimed.

The earlier 2026-11-20 diagnostic inventory and the 2026-11-27 audit in
`out/verification/matching-cpp-audit-20261127/` are not current source-wide
baselines. This slice establishes only the above selected-TU change. The
other ownership/layout, header/include, domain-constant and performance
diagnostics remain subject to their individual source review.

## Code review and retrospective

Author's **Standards review**: no P0/P1/P2 finding in the scoped patch.
The change retains aggregate initialization, the existing public test seam,
Google changed-line formatting, all measured ABI layout properties, and
the original explicit-result factory paths. No new duplication, speculative
abstraction or other applicable Fowler design smell was introduced.

Author's **Spec review**: no P0/P1/P2 finding for this bounded repair.
The new test reproduces the invalid default-accepted state and verifies the
requested fail-closed behavior. There are no changes to `.clang-tidy`,
report-only CI, the seven enabled check families, Kafka/FIX/protobuf bytes,
the Matching core state machine or Lease ownership. Issue #210 still has
unresolved diagnostic-classification acceptance criteria. Independent
parallel agent review was attempted but could not be scheduled because the
shared agent environment reported `CHATS_AT_ONCE`; this limitation does not
upgrade the author's review to an independent review.

Future batches should capture a per-source hash alongside the selected
translation-unit Clang-Tidy output before editing and retain explicit
`RED`/`GREEN` test evidence for changed behavior. Once concurrent Native WIP
has stabilized, rerun a complete `full-clang-tidy-report` for a new unique
warning inventory. The existing advisory CI job already runs analysis, so
no duplicate CI job or new suppression is needed for this slice.
