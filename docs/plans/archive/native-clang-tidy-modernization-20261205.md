# Native clang-tidy modernization — 2026-12-05

Related: [Issue #210](https://github.com/WenHsuanYu/SimpleMatch/issues/210),
[ADR-0021](../adr/0021-native-clang-tidy-baseline.md),
[prior remediation plan](native-clang-tidy-issue-210-remediation-20261127.md).

## Scope and acceptance

The approved work is a behavior-preserving C++20 modernization under the
new clang-tidy policy, not a new policy or a deployment. Retain the existing
CI advisory entry point, all enabled checks and independent test oracles.
Use the current master worktree only; preserve unrelated WIP. Do not
change wire formats, public signatures, aggregate/enum layouts, Kafka
ACK-before-commit, deterministic replay, Lease fencing, SPSC ordering,
allocation budgets, or exception/fail-closed behavior to silence diagnostics.

Each accepted batch must:

1. Capture the same enabled checks, LLVM version, compilation database
   identity, owned source hashes and exact 33-TU coverage. Generated and
   vendor sources are not edit destinations.
2. Export fix-its before source edits. Review complete replacement groups,
   including header destinations, exact offsets and overlap; apply only
   proven equivalent changes. No global `-fix`, `-fix-errors`, reformat,
   blanket suppressions or disabling checks.
3. Verify a failing diagnostic or relevant behavioral test before the
   edit; use a new regression test for a confirmed behavioral defect, not
   a redundant test that reproduces an already covered invariant.
4. Build current sources and run the owning focused and non-broker Native
   CTest suites; do not connect tests to canonical/shared Kafka. Confirm
   public signatures/layout, ownership and hot-path costs where affected.
5. Re-run the current analyzer and distinguish deleted, unchanged, moved
   and introduced diagnostic identities. No new diagnostic is acceptable
   merely because the aggregate warning count fell.
6. Review the final diff separately for specification/behavior and for
   coding standards/security. Record unresolved findings and evidence
   limitations. Do not claim full Local or hosted acceptance.

## Risk-ranked rule classification

| Priority | Rule cohort | Treatment |
| --- | --- | --- |
| 0 | unchecked optional access; unused return value; concurrency MT-unsafe; analyzer; memory/bounds/union/casts | Trace real preconditions, ownership, errors and thread model; separate GTest assertion/valid boundary cases from confirmed hazards. Do not replace unchecked dereference mechanically with throwing value(), or ignore error returns. |
| 1 | exact mechanical readability/modernize equivalents | Review exported replacements first. Prefer private parameter-name consistency, redundant syntax, equivalent local expressions and explicitly typed constants where type, initialization, overload and lifetime are unchanged. |
| 2 | redundant member initialization; special members; member initialization; value-param; static member candidates | Review construction and copy/move semantics, ABI, public API, aggregate and noexcept properties. A change to default/sentinel state, atomic initialization or pass-by-reference is not automatically safe. |
| 3 | magic numbers | Inspect independently named fixture/production/protocol invariants. Retain literal test oracle values where naming obscures the contract or shares implementation constants. No invented public constants or changes to integer type. |
| 4 | cognitive complexity; swappable parameters; performance | Small seam with existing behavioral tests. Retain strongly typed value boundaries, capacity, sequencing, hot-path allocations; avoid abstraction introduced solely to reduce a score. |

## Style and evidence principles

Apply Jason Turner's C++ Best Practices as engineering guidance: narrow
lifetimes, RAII, const/constexpr when accurate, clear value semantics,
type-safe APIs, and performance grounded in actual cost. Do not introduce
C++23/26 language/library dependencies into this C++20 project. Do not
substitute style preferences for semantic evidence.

- [Jason Turner, C++ Best Practices — Style](https://github.com/cpp-best-practices/cppbestpractices/blob/master/03-Style.md)
- [Safety](https://github.com/cpp-best-practices/cppbestpractices/blob/master/04-Considering_Safety.md)
- [Performance](https://github.com/cpp-best-practices/cppbestpractices/blob/master/08-Considering_Performance.md)
- [LLVM clang-tidy options and exported replacements](https://clang.llvm.org/extra/clang-tidy/index.html)
