# Adopt a systems-oriented Native clang-tidy policy

Status: Accepted for Local-only strict-by-default analysis; no Hosted analyzer.

Related: [Issue #210](https://github.com/WenHsuanYu/SimpleMatch/issues/210).
Retained advisories are not evidence of repaired defects or unrelated Native certification.

## Decision

Use the root `.clang-tidy` and test-scoped `matching-engine/tests/.clang-tidy`.
The owner's strict-by-default decision supersedes the previous advisory
severity under #210. Direct clang-tidy and the CMake report inherit
`WarningsAsErrors: '*'` from the root configuration without a global
command-line override. After source review, explicitly owner-approved
individual checks may be excluded from error promotion in
`WarningsAsErrors`; they remain enabled and emit warnings. Record the
approval, rationale and validation under the
[static-analysis change policy](../agents/static-analysis-changes.md).
Compiler/tool failure, unapproved errors and incomplete analysis fail;
confirmed material defects and unaccepted high-impact risks block acceptance
even when reported as warnings.
The owner approved two additional exclusions on 2026-12-18, matching the
working-tree policy: disable `portability-template-virtual-member-function`
at the root, and `readability-function-size` only in the test configuration.
The former reports template instantiation portability in the pinned
OpenTelemetry dependency; the latter counts macro-expanded test assertions.
Retain the production function-size thresholds, the production cognitive
complexity threshold of 25, and the existing test-only cognitive-complexity
exclusion. Preserve all other committed checks and severity.

The owner also approved two source-local `readability-function-size`
exceptions on 2026-12-18: `run_live_partition` and the
`PartitionReplayCoordinator` constructor. Both require five independent
parameters against the production threshold of four. Retain their explicit
lifecycle, ownership and capacity dependencies instead of bundling arguments
solely for the metric. Suppress only this checker at each reported definition;
retain the production threshold and all other diagnostics.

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
  exclusions; both scopes use the root severity policy.
- Treat test complexity as a review concern, not a numerical acceptance
  condition. Macro expansion and independent multi-step test oracles may
  inflate the metric; do not split tests or weaken assertions solely to
  reduce its score. This follows the project-specific rule selection
  approach used by ClickHouse and Cppcheck.

Use native LLVM 21.1.8 locally only, with the native Local CMake report
and LLVM diagnostics. Preserve source coverage, the configured severity and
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
