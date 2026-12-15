# Native C++ static analysis

The native CMake build uses C++20, `-Wall -Wextra -Wpedantic` with GCC/Clang,
and separate ASan/UBSan configuration. It exports
`compile_commands.json`, which lets clang-tidy analyze each translation
unit with its real compiler flags and vcpkg include directories.

## Google style and clang-tidy checks

The root `.clang-format` uses `BasedOnStyle: Google` for C++ formatting, with
`ColumnLimit: 0` explicitly disabling column-width restrictions.
Formatting is a separate operation from clang-tidy. This policy does not
reformat existing Native sources or add a repository-wide formatting gate.

The root `.clang-tidy` enables the following broad check families, with
explicit exclusions for non-target platforms, duplicate aliases and selected
style/design refactorings:

- `clang-analyzer-*`
- `bugprone-*`
- `modernize-*`
- `performance-*`
- `readability-*`
- `cppcoreguidelines-*`
- `misc-*`
- `concurrency-*`

The policy also selects specific Google and portability checks, retains
Google-style leading return types and consolidates CERT ERR33-C return-value
coverage into `bugprone-unused-return-value`. The effective set depends on
the configured LLVM release; overlapping diagnostics are not independent defects.
See [ADR-0021](../adr/0021-native-clang-tidy-baseline.md).

`readability-function-size` is enabled for the Native sources with limits of
200 lines, 120 statements, 10 branches, nesting depth 4, 20 local variables,
and 4 parameters. Exceeding a limit produces a diagnostic for review; it does
not by itself establish that extracting a function would improve the design.

Direct clang-tidy invocations and CMake reports use advisory severity
(`WarningsAsErrors: '-*'`). The developer's risk-based acceptance in
[#210](https://github.com/WenHsuanYu/SimpleMatch/issues/210) governs both.
An optional explicit `--warnings-as-errors='*'` invocation promotes
diagnostics to errors for investigation; its exit code is not a separate
acceptance gate.
`matching-engine/tests/.clang-tidy` inherits the root policy, except that
`readability-function-cognitive-complexity` is excluded for test,
benchmark and fixture translation units. GTest macro expansion and
independent regression oracles can inflate that metric; reviewers still
assess test readability and regression value. Production translation
units retain the root threshold of 25. Both scopes retain all other
checks and inherit advisory severity. Do not pass a root-only
`--config-file` when relying on inheritance. The CMake report
target explicitly passes `-warnings-as-errors=-*` so local
reports remain **advisory-only** without disabling enabled checks. Compiler
errors and tool failures still fail. Formatting remains separate:
clang-tidy uses `FormatStyle: none`; the Google formatting preset is unchanged.

## Reproducing the report

Use the existing vcpkg root and the opt-in native preset:

```sh
export VCPKG_ROOT=/path/to/vcpkg
cmake --preset clang-tidy-report
cmake --build --preset clang-tidy-report --parallel 2
```

The build preset explicitly targets `simplematch_clang_tidy_report`;
the target is not part of `ALL`, `CTest`, or `nativeTest`.
The target builds its Native prerequisites and invokes `run-clang-tidy`
against the compilation database. It analyzes handwritten
`matching-engine/src/*.cpp`, `matching-engine/tests/*.cpp`, and the
project-owned headers included by those files. Generated protobuf
`*.pb.cc` and vcpkg/third-party headers are not analysis entry points.
The analyzer presets disable unused C++20 module dependency scanning.
With local GCC 15 and CMake 4.4, that scanner adds GCC-specific
`-fdeps-format`, `-fmodule-mapper`, and `-fmodules-ts` arguments
which clang-tidy 21 cannot parse. This toggle changes only the
analysis presets; the ordinary Native presets retain their defaults.

To include the optional Kafka/messaging Native targets, configure and
build the dedicated full preset instead:

```sh
cmake --preset full-clang-tidy-report
cmake --build --preset full-clang-tidy-report --parallel 2
```

This second preset is available for fuller coverage. Its dependencies
are wider than the ordinary `clang-tidy-report` preset.

Use native LLVM 21.1.8 and its matching upstream `run-clang-tidy` from
the installed toolchain. CMake rejects a missing tool or any other
clang-tidy version, regardless of older cached version expectations.
Select the installed executable and runner with
`SIMPLEMATCH_CLANG_TIDY_EXECUTABLE` and
`SIMPLEMATCH_RUN_CLANG_TIDY_EXECUTABLE` if an older path is cached.
Ordinary Native, sanitizer and Kafka presets are unchanged.

You can inspect the configuration and Google formatting without
changing source files:

```sh
clang-tidy --verify-config -p out/build/clang-tidy-report matching-engine/src/input_offset_ledger.cpp
clang-tidy --list-checks -p out/build/clang-tidy-report matching-engine/src/input_offset_ledger.cpp
clang-format --style=file matching-engine/src/input_offset_ledger.cpp
```

Do not run `clang-tidy -fix` or `clang-format -i` on the whole
codebase. Isolate deliberate formatting changes from business logic
changes, and review runtime/hot-path allocation, ABI, FIX/Kafka and
protobuf contract effects before adopting automated fixes.

For a narrow `clang-tidy -fix` batch, first capture the current source
hashes and export the proposed replacements without editing files.
Check each replacement destination, including included headers. Select
the smallest owned source and check set that preserves required behavior.
Use a compilation database whose generated protobuf headers and other
build prerequisites are available. A configured but unbuilt directory
does not meet this condition. Do not use `-fix-errors` to bypass parsing
failures. After each accepted batch, inspect the diff and run the focused
checks, source-aligned build and relevant CTest suites. Keep unresolved
advisory findings explicit rather than suppressing entire check families.
In particular, do not add implementation-only `<bits/...>` headers just
because `misc-include-cleaner` proposes them for standard-library literals
or POSIX structures. Keep supported public providers such as `<chrono>` and
Linux-guarded `<sys/resource.h>`, and review `nlohmann/json_fwd.hpp` against
the already-required full `<nlohmann/json.hpp>` definition. Do not remove
canonical vendor entry-point headers based only on provider attribution.
When diffing analyzer results, deduplicate by owned source path, line,
column and complete combined check tag. A single header warning can use
slightly different wording across TUs (such as `default destructor`
versus `destructor`); establish that the source identity is unchanged
before treating the wording change as a newly introduced warning.
For `cppcoreguidelines-avoid-magic-numbers` and
`readability-magic-numbers`, first inspect exported replacement counts.
These checks can report many literals without supplying a safe fix-it:
they cannot infer whether a number is a protocol constant, domain
invariant, capacity limit, benchmark input, or independent test oracle.
Use named, type-preserving `constexpr` values for reviewed production
invariants; keep independently worked test expectations independent
from those implementation constants. A zero-replacement `-fix` run is
diagnostic evidence, not a completed automated repair.

## Local reports and proposed fixes

The report target writes LLVM's native `clang-tidy-diagnostics.yaml` in
the selected build directory, replacing the previous export. Preserve the
relevant local diagnostics, log, tool version and compilation-database
identity in the run-owned `out/verification/native-clang-tidy/` evidence
directory when recording a review.
Treat every diagnostic as a candidate requiring source review, not a
proven defect. Review replacement hunks, headers shared by compilation
units, return-type style and semantic effects before any `-fix`.
Neither a report nor a proposed automatic edit replaces the mandatory
Native CTest suite or complete Local certification.

## Local-only enforcement

clang-tidy is a Local development and review
tool, not a GitHub Actions job or a Gradle verification gate. Native Verification
continues its independent `ci-messaging` configure, build and CTest. No Hosted
analyzer installer, report adapter, upload or replacement workflow remains.

For full-source review, compare the selected handwritten translation units
in the compilation database with the Git-tracked Native source set. Require
all tracked handwritten C++ translation units exactly once, three generated
protobuf units in the full database but excluded from analysis, a successful
native runner exit and a fresh native YAML export. Record the actual
per-scope enabled check lists, exact clean Git tree (or source/config
fingerprints) and compilation database digest; verify source/config and
database remain unchanged through analysis. Retain the
approved families and at least 300 checks. The ordinary preset is not
full messaging coverage. Use native Git, compilation database, LLVM check
lists, diagnostics and exit status rather than a permanent CI report parser.
Incomplete coverage or compiler/tool failure is not an analysis PASS.
Warnings require risk disposition, not a zero-warning count. Individually
review confirmed or plausible high-impact correctness, lifetime, memory,
ownership, concurrency and failure-contract findings. Fix confirmed material
defects with applicable regression evidence; unresolved unaccepted high-impact
risk blocks acceptance. Justified low-risk advisories may be grouped by
rule or homogeneous contract with representative source evidence. New
actionable defects or unexplained diagnostic regressions are unacceptable.
Do not treat unchanged warning counts as diagnostic parity, disable checks
or suppress findings to obtain a passing exit status.

Reference: [C++ Best Practices CMake template](https://github.com/cpp-best-practices/cmake_template).
The template's current clang-tidy config disables `google-*`; this
repository intentionally enables Google checks instead.
