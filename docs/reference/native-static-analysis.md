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

Direct clang-tidy invocations use `WarningsAsErrors: '*'`.
`matching-engine/tests/.clang-tidy` inherits the root policy, except that
`readability-function-cognitive-complexity` is excluded for test,
benchmark and fixture translation units. GTest macro expansion and
independent regression oracles can inflate that metric; reviewers still
assess test readability and regression value. Production translation
units retain the root threshold of 25. The existing test-only advisory
severity for magic numbers, non-const globals and mixed member visibility
is unchanged, as are all other checks. Do not pass a root-only
`--config-file` when relying on inheritance. The CMake report
target explicitly passes `-warnings-as-errors=-*` so local and hosted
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
the target is not part of `ALL`, `CTest`, `nativeTest`, or `verifyAll`.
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

CI can set `SIMPLEMATCH_EXPECTED_CLANG_TIDY_VERSION` and
`SIMPLEMATCH_EXPECTED_RUN_CLANG_TIDY_SHA256` while configuring the analyzer
preset. Missing tools, a version mismatch or a runner SHA-256 mismatch
fail configuration before any analyzer execution. These opt-in checks do
not alter the existing Native, sanitizer or Kafka development presets.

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

Clang-tidy reports and compilation-database identities belong to the
run-owned `out/verification/native-clang-tidy/` evidence directory.
Treat every diagnostic as a candidate requiring source review, not a
proven defect. Review replacement hunks, headers shared by compilation
units, return-type style and semantic effects before any `-fix`.
Neither a report nor a proposed automatic edit replaces the mandatory
Native CTest suite or complete Local certification.

## Enforcement status and next gate

The existing Native CI performs `ci-fast` configure, build, and CTest.
It does not run the analyzer. The separate
`.github/workflows/ci-native-clang-tidy.yml` workflow runs the full
Kafka/messaging analyzer preset in **advisory-only** mode on Ubuntu 24.04.
It pins the LLVM `clang-tidy` 21.1.6 wheel and the matching upstream
`run-clang-tidy.py` script by SHA-256. That version is
deliberately distinct from the original local 21.1.8 pilot: a 21.1.8
`clang-tidy` wheel was not available when the CI pair was selected.
The workflow does not run `clang-format`. Formatting remains separate.
The report records the actual enabled checks for its toolchain.

Before analysis, the workflow checks the complete set of Git-tracked
handwritten C++ translation units against the compilation database using the
same source filter as `run-clang-tidy`. It requires a successful runner exit
and a fresh merged YAML export: the pinned runner writes that file only after
awaiting all selected translation units, including those with no warnings.
The compilation database must remain unchanged. Generated protobuf
and third-party translation units remain excluded. The full preset must
still contain its three generated protobuf units. The enabled check list
must retain coverage from the seven original approved families (including
the selected Google checks) and at least 300 checks.

The workflow serves two purposes. GitHub Actions reports tool failures,
invalid configuration and incomplete analysis. The analyzer step log shows
**every diagnostic location and message**. Existing clang-tidy warnings
remain advisory. They do not fail the job or establish a clean baseline.

After a successful analysis, the workflow uploads `native-tidy-report.json`.
It contains:

- The GitHub run's commit SHA, recorded as metadata without a second checkout comparison.
- The clang-tidy version, expanded check names, analyzed source paths and
  digest for the generated compilation database. The checkout commit identifies
  the owned source and both root and test check policies; the advisory report
  overrides the strict-test severity policy.
- The warning count, distinct location count, counts by diagnostic tag,
  and one repository-relative example for up to ten frequent tags.

Examples are **not** a complete diagnostic inventory. Read the analyzer
step log to find all warnings. The artifact does not store raw diagnostic
messages, source excerpts or private payloads. GitHub retains the report
for 14 days. The workflow does not modify Native source files.

GitHub Actions is the only owner of CI execution status. The evidence-upload
step uses `if: always()`, so it is attempted even after an earlier step fails.
Missing evidence fails that step through `if-no-files-found: error`; an upload
attempt or artifact alone cannot turn an earlier failure into PASS. Read the
step logs when a job fails.
The reporter fails the job if source coverage or diagnostic parsing is
incomplete. A later failure or cancellation can still leave an uploaded
report. **The GitHub job conclusion is the authoritative execution result.**
Check the actual run, `head_sha`, job conclusion and report before claiming
Hosted PASS.

The workflow owns tool installation and supply-chain pinning, including
PyYAML for the native diagnostic export. CMake verifies the analyzer version
and official runner SHA-256 and keeps the local report target unchanged.
The CI helper `tools/native/clang_tidy_ci.py` checks source coverage and
summarizes LLVM's structured diagnostics using PyYAML. The temporary native
export is not an uploaded artifact. No step repeats these checks.
The workflow does not add a separate adapter test file.

Before enabling a blocking Native CI lint gate:

1. Pin the clang-tidy and runner versions used locally and in CI.
2. Capture check-name lists and findings for both ordinary Native and
   optional messaging targets.
3. Classify true positives and false positives, especially for
   protocol literals, ownership, API boundaries, and hot-path copies.
4. Select an explicit high-signal initial blocking subset with a
   negative fixture and an allowed counterpart; avoid blanket `NOLINT`.
5. Publish a source-aligned report artifact and verify that the gate
   fails for the selected violation while ordinary CTest remains green.

Reference: [C++ Best Practices CMake template](https://github.com/cpp-best-practices/cmake_template).
The template's current clang-tidy config disables `google-*`; this
repository intentionally enables Google checks instead.
