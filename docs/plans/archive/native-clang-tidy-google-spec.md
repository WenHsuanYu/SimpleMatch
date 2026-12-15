# Spec: Google-Style clang-tidy for Native C++

Date: 2026-11-16 (Asia/Taipei).
Method: `to-spec`, `codebase-design`, and `code-review`.

## Problem Statement

Before this pilot, the Native C++ build enabled `-Wall -Wextra -Wpedantic` and had
AddressSanitizer/UndefinedBehaviorSanitizer presets. It exported a CMake
compilation database but had no repository-level clang-tidy policy,
Google-style formatting configuration, or clang-tidy build integration.
Compiler warnings cannot replace higher-level static checks for ownership,
readability, modern C++ practices, or suspicious code.

The developer requests Google style and checks from `clang-analyzer-*`,
`modernize-*`, `performance-*`, `readability-*`,
`cppcoreguidelines-*`, and `misc-*`. Google `google-*` checks and
Google clang-format formatting are also part of the intended style.

## Solution

Provide one root clang-tidy configuration enabling exactly those seven
named check families, including `google-*`, without blanket disabling
any requested family. Use the Google preset for formatting and for
clang-tidy fix formatting. Analyze handwritten Native C++ translation
units and owned headers, not CMake-generated protobuf implementations
or third-party/system headers.

Wire clang-tidy to CMake behind an opt-in configuration so existing
Debug, CI, sanitizer, and full-native presets remain unchanged.
First collect real findings and classify false positives. Promote the
analysis to a default blocking CI gate only after a clean, reviewed
baseline and a reproducible toolchain/version decision.

## User Stories

1. As a Native contributor, I want the six requested check families so that correctness, modernization, performance, and readability defects surface.
2. As a contributor, I want Google C++ conventions so that style is consistent and independently inspectable.
3. As a maintainer, I want a fixed root policy file so that local developers and CI use the same check selection.
4. As a reviewer, I want the selected checks listed and version-validated so that wildcard behavior is not silently misunderstood.
5. As a Native developer, I want CMake to invoke clang-tidy when explicitly requested so that the compile commands and dependency paths stay correct.
6. As a CI maintainer, I want the existing Native builds unchanged until the baseline has been reviewed,
   so that an opt-in analyzer does not break unrelated acceptance.
7. As a maintainer, I want generated protobuf code excluded so that machine-generated formatting is not treated as handwritten code debt.
8. As a contributor, I want third-party headers excluded from reported diagnostics so that findings are actionable within this repository.
9. As a reviewer, I want an evidence-backed findings inventory so that rule activation does not imply that the current source is already compliant.
10. As a maintainer, I want the analyzer version recorded so that differences in available checks and diagnostics are attributable to the toolchain.
11. As a developer, I want formatting changes to remain explicit so that configuring a formatter never silently rewrites Native implementations.
12. As a maintainer, I want a documented CI ratchet decision so that report-only adoption is not misrepresented as full enforcement.

## Implementation Decisions

- Use one root clang-tidy YAML configuration, Google `google-*`
  checks, and Google clang-format style.
- Enable `clang-analyzer-*`, `modernize-*`, `performance-*`,
  `readability-*`, `cppcoreguidelines-*`, `misc-*`, and `google-*`.
- Keep warnings visible without upgrading all existing findings to
  build errors before triage.
- Make CMake integration opt-in through a dedicated Native preset.
  Existing presets and Native CI paths continue to build normally.
- Use an opt-in, non-default CMake custom target that invokes
  `run-clang-tidy` with its compilation database. Restrict the
  selected translation units with a source-path regex rather than
  setting `CXX_CLANG_TIDY` on targets that also compile generated
  protobuf files.
- Preserve the existing C++20 standard, Ninja/vcpkg dependency model,
  Native target graph, compiler warnings, and ASan/UBSan controls.
- Do not copy the reference template's `-google-*` exclusion; that
  conflicts with this repository's explicit Google-style choice.
- Do not auto-apply `--fix` or `clang-format -i` to existing sources.
- Keep any future suppression justified per rule and bounded to
  a named source construct, rather than a blanket ruleset exclusion.
- Disable unused C++20 module dependency scanning in analyzer-specific
  presets only. The local CMake/GCC combination otherwise adds
  GCC-only module-scanner options that clang-tidy cannot parse.

## Testing Decisions

The primary seam is a Native CMake build generated with compile commands.
It must invoke clang-tidy with the repository policy on a handwritten
translation unit and must not invoke clang-tidy on generated protobuf
files. Configuration validation is a separate, inexpensive seam.

- **AC-01:** Both root style files are parseable by installed LLVM tools.
- **AC-02:** The enabled clang-tidy check list includes every requested
  family plus Google checks, with no global family exclusion.
- **AC-03:** Google style is available to clang-format and to clang-tidy.
- **AC-04:** Existing Native CMake presets remain unchanged in behavior.
- **AC-05:** The opt-in preset activates clang-tidy; missing analyzer
  executables produce a clear configure failure.
- **AC-06:** Generated protobuf implementations are not analyzed;
  handwritten sources and owned headers remain in scope.
- **AC-07:** A representative owned source file is analyzed with a real
  compilation database; findings and tool version are recorded.
- **AC-08:** An unmodified standard Native build and existing CTest
  behavior remain unaffected.
- **AC-09:** A diagnostics inventory distinguishes actionable findings,
  style-only results, third-party effects, and analysis errors.
- **AC-10:** The current CI enforcement status is documented precisely;
  no Hosted or mandatory gate is claimed without a real run.
- **AC-11:** The change does not modify business behavior, generated
  code, dependencies, Docker, or canonical Kubernetes resources.
- **AC-12:** Final source diff, user WIP preservation, and test evidence
  are reviewed along Standards and Spec axes.

## Out of Scope

- Refactoring all historical Native C++ to pass every enabled check.
- Enabling `WarningsAsErrors: '*'` immediately.
- Mass formatting or automatic fixes.
- Importing the template's full CMake/CPM/dependency architecture.
- Replacing existing CTest, sanitizer, or Java quality gates.
- Enabling new Java PMD/Checkstyle/ArchUnit rules without the separate
  developer approval and evidence required by Java quality policy.

## Further Notes

- Reference: https://github.com/cpp-best-practices/cmake_template
- Reference policy: https://github.com/cpp-best-practices/cmake_template/blob/main/.clang-tidy
- LLVM checks: https://clang.llvm.org/extra/clang-tidy/checks/list.html
- CMake linting: https://cmake.org/cmake/help/latest/prop_tgt/LANG_CLANG_TIDY.html
- CMake's source-level `SKIP_LINTING` property is available since 3.27.
- The local analyzer initially observed is clang-tidy 21.1.8.
  The precise set of available wildcard-matched checks is
  version-dependent, so diagnostic baselines must record the version.
