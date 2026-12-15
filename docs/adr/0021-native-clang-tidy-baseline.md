# Adopt a systems-oriented Native clang-tidy policy

Status: Accepted for Local-only advisory analysis; no Hosted analyzer.

Related: [Issue #210](https://github.com/WenHsuanYu/SimpleMatch/issues/210).
Retained advisories are not evidence of repaired defects or unrelated Native certification.

## Decision

Use the root `.clang-tidy` and test-scoped `matching-engine/tests/.clang-tidy`.
Keep direct clang-tidy and CMake reporting advisory with
`WarningsAsErrors: '-*'` and the existing `-warnings-as-errors=-*` report
override. The owner-approved #210 risk disposition, not zero warnings,
is the acceptance standard. Compiler/tool failure and incomplete analysis
remain failures; confirmed material defects and unaccepted high-impact
risks block acceptance.
Exclude `readability-function-cognitive-complexity` only in the test configuration;
retain the production threshold of 25, all other configured checks and the
advisory override.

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
  exclusion; both scopes inherit advisory severity.
- Treat test complexity as a review concern, not a numerical acceptance
  condition. Macro expansion and independent multi-step test oracles may
  inflate the metric; do not split tests or weaken assertions solely to
  reduce its score. This follows the project-specific rule selection
  approach used by ClickHouse and Cppcheck.

Use native LLVM 21.1.8 locally only, with the native Local CMake report
and LLVM diagnostics. Preserve source coverage, advisory semantics and
independent Native build/CTest gates. Review wildcard membership and
overwritten defaults during LLVM upgrades.

## References

- [ClickHouse clang-tidy](https://github.com/ClickHouse/ClickHouse/blob/master/.clang-tidy)
- [Cppcheck clang-tidy](https://github.com/cppcheck-opensource/cppcheck/blob/main/.clang-tidy)
- [LLVM cognitive complexity](https://releases.llvm.org/21.1.2/tools/clang/tools/extra/docs/clang-tidy/checks/readability/function-cognitive-complexity.html)
- [Google code review standard](https://google.github.io/eng-practices/review/reviewer/standard.html)
- [LLVM clang-tidy checks](https://releases.llvm.org/22.1.0/tools/clang/tools/extra/docs/clang-tidy/checks/list.html)
- [C++ Core Guidelines](https://isocpp.github.io/CppCoreGuidelines/CppCoreGuidelines)
- [Native C++ static analysis](../reference/native-static-analysis.md)
