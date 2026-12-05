# Adopt a systems-oriented Native clang-tidy policy

Status: Accepted for local configuration; hosted analyzer remains advisory.

Related: [Issue #210](https://github.com/WenHsuanYu/SimpleMatch/issues/210).
The source-aligned [residual diagnostic disposition](../plans/archive/native-clang-tidy-modernization-20261205.md#residual-risk-disposition-210)
records retained advisories, bounded follow-ups and independent review.
Adopting this policy does not equate retained advisories with repaired
defects or certify unrelated Native changes.

## Decision

The developer explicitly authorized installing the reviewed configuration
in SimpleMatch (2026-12-05). Adopt the root `.clang-tidy` and test-scoped
`matching-engine/tests/.clang-tidy`. The versioned configuration records
the exact rule additions, exclusions and options. Keep the existing CMake
report advisory by explicitly passing `-warnings-as-errors=-*`. This
separates strict direct developer invocations from the existing diagnostic
CI interface without changing Native test gates. The developer subsequently
authorized excluding `readability-function-cognitive-complexity` only under
`matching-engine/tests/.clang-tidy`. Retain the production check and its
threshold of 25, all other checks, and the existing advisory override.

## Rationale

- Expand defect-oriented coverage with bugprone and concurrency, selected
  Google/portability checks, canonical aliases, and merged CERT ERR33-C
  function coverage. The function list overrides LLVM defaults.
- Follow selected ClickHouse exclusions for platform-specific analyzers,
  intentional layout and refactorings with ABI or semantic trade-offs.
  Retain pointer arithmetic, array decay, reinterpret casts, unused-return
  and thread-safety diagnostics; review intentional low-level boundaries.
- Separate include hygiene and const-correctness audits. Preserve public
  header contracts, move semantics and independent test oracles. Use the
  POSIX/glibc MT-unsafe union, permit do-while macros, and diagnose runs of
  three or more swappable parameters.
- Limit header diagnostic output to first-party paths, with nested external
  and generated exclusions. Preserve the CMake translation-unit source
  filter separately. Tests inherit checks except the approved complexity
  exclusion and retain the three existing severity exceptions.
- Treat test complexity as a review concern, not a numerical acceptance
  condition. Macro expansion and independent multi-step test oracles may
  inflate the metric; do not split tests or weaken assertions solely to
  reduce its score. This follows the project-specific rule selection
  approach used by ClickHouse and Cppcheck.

## Focused verification

At initial adoption, local LLVM 21.1.8 verified both configurations without
errors. Production and tests expanded to the same 338 checks (previous
root: 332), retaining the original seven check families and exceeding
the minimum of 300. Effective check options matched. Temporary
magic-number fixtures reject
literal 42 in production, warn without failure in tests, accept literal 1,
and warn without failure in both scopes with the advisory override.
Eight additional positive/negative cases verify dropped/used fclose results,
ordinary/macro do-while, three/two swappable parameters and localtime versus
localtime_r. A header fixture reports an owned header while excluding
generated, third-party, protobuf and FlatBuffers-style headers introduced
through ordinary includes. All focused fixtures passed; no permanent fixture
or source suppression was added. A malformed C++ fixture still fails with
`clang-diagnostic-error` when the advisory override is supplied.

The initial full local advisory scan exited 0 and matched all 33 Git-tracked
handwritten translation units (16 production, 17 tests), excluding three
generated protobuf units. It emitted 1,347 warnings at 762 distinct sites
(path, line, column and complete check tag), with no errors. The three
largest groups were magic numbers (418 sites), unchecked optional access
(160), and cognitive complexity (59). This is an advisory baseline, not a
clean strict scan or a defect count. The scan used a temporary copy of the
current full-native-dev compilation database, removing exactly three
GCC-specific module-scanning flags per entry; the original database was
unchanged and the temporary copy was removed. The scan did not run the
CMake build target or the hosted report workflow.

This does not certify the LLVM 21.1.6 hosted run or complete Local acceptance.
Reference rules were reviewed against LLVM 22.1; CI remains pinned to 21.1.6.
Review wildcard membership and overwritten defaults during LLVM upgrades.

## Test complexity scope validation

Local LLVM 21.1.8 verifies both configurations. The effective production
check set is unchanged at 338; the test set contains 337, differing only
by the approved complexity exclusion. The production threshold remains
25. A temporary complex function is rejected in strict production and
not diagnosed for complexity in test scope. Both scopes reject unchecked
optional access in strict mode, report it in advisory mode, accept guarded
access, and fail on malformed C++ even in advisory mode.

The source-aligned full advisory rescan uses the same compilation database
and exact 33 handwritten TUs as the pre-policy baseline. Of 59
source/config fingerprints, only `matching-engine/tests/.clang-tidy`
changes. The scan exits 0 with no compiler errors: 86 to 46 unique
diagnostic tuples, 147 to 107 emissions. Exactly 40 test-complexity
diagnostics disappear; all other diagnostic identities and emissions
match. These are policy exclusions, not 40 repaired defects. Local
evidence: `out/verification/native-clang-tidy/test-complexity-policy-181pg9ta/`.
No Native source, test oracle, root policy, CI workflow or other gate
changes. Hosted analyzer and deployment acceptance are not re-executed.

## References

- [ClickHouse clang-tidy](https://github.com/ClickHouse/ClickHouse/blob/master/.clang-tidy)
- [Cppcheck clang-tidy](https://github.com/cppcheck-opensource/cppcheck/blob/main/.clang-tidy)
- [LLVM cognitive complexity](https://releases.llvm.org/21.1.2/tools/clang/tools/extra/docs/clang-tidy/checks/readability/function-cognitive-complexity.html)
- [Google code review standard](https://google.github.io/eng-practices/review/reviewer/standard.html)
- [LLVM clang-tidy checks](https://releases.llvm.org/22.1.0/tools/clang/tools/extra/docs/clang-tidy/checks/list.html)
- [C++ Core Guidelines](https://isocpp.github.io/CppCoreGuidelines/CppCoreGuidelines)
- [Native C++ static analysis](../reference/native-static-analysis.md)
