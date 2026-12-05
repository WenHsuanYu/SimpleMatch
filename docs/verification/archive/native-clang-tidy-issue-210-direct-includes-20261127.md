# Issue #210: Remaining Native Direct Include Remediation

Date: 2026-11-27 (Asia/Taipei). Baseline local `master` HEAD:
`5d14af2f150e6f4293fbb30b9790ea035fae8002`. Scope is only handwritten
Native C++ translation units and documentation. This is not Hosted CI,
deployed Kubernetes, or a Kafka Broker acceptance result.

## Acceptance and source alignment

LLVM clang-tidy **21.1.8** analyzed exactly **33/33 tracked handwritten
`matching-engine/src/*.cpp` and `matching-engine/tests/*.cpp` translation
units** against the full messaging compilation database. The other three
database entries are generated Protobuf implementations and were not
analysis entry points. The before and final analyzer runs both exited 0
with zero Clang parsing errors. Current source, check policy, compilation
database and raw analysis hashes are recorded together in
`out/verification/clang-tidy-210-direct-remaining-20261127/`.

Unique warning identity is the tuple of repository-relative path, line,
column and **full combined check tag**. Header diagnostics repeated across
TUs are deduplicated. The combined magic-number check tag is counted once
per location, not once per check name.

| Metric | Before | Final | Change |
| --- | ---: | ---: | ---: |
| Handwritten TU coverage | 33/33 | 33/33 | unchanged |
| Unique warning sites | **922** | **855** | **-67 (7.3%)** |
| Owned warning emissions | 3,700 | 3,633 | -67 |
| Combined check tags | 34 | 34 | unchanged |
| `misc-include-cleaner` unique sites | **101** | **34** | **-67 (66.3%)** |
| Compiler or analyzer parser errors | 0 | 0 | unchanged |

The full raw warning logs, exact 855-site residual ledger,
`final-verified-summary.json`, per-check deltas, source hashes and
replacement previews are in the ignored run-owned evidence directory.
For tracked review, the 34 check counts are in
[`native-clang-tidy-issue-210-after-direct-20261127-checks.csv`](native-clang-tidy-issue-210-after-direct-20261127-checks.csv).

## Exhaustive fix-it review and application

Read-only `clang-tidy --export-fixes` was run on all **24 TUs** that held
the 101 initial Direct Include warning sites. Each diagnostic was
classified using its actual replacement destination, inserted text,
source line and the owning declaration provider. The full 101-row
review is recorded in
[`native-clang-tidy-issue-210-direct-includes-20261127-decisions.csv`](native-clang-tidy-issue-210-direct-includes-20261127-decisions.csv).

The preview initially identified 33 additive header replacements, six
removals of verified unused includes, 18 deferred operations and 44
warnings without fix-its. The scoped **`clang-tidy -fix`** pass applied
all **39 initially selected replacements** to 15 owned `.cpp` files.
It used only `misc-include-cleaner`, reviewed per-source diagnostic line
filters, and a header filter preventing shared-header changes.

One apparent direct provider insertion, `<time.h>` for `clock_gettime`,
introduced `modernize-deprecated-headers` and was **reverted**. The final
accepted patch therefore retains **32 direct include additions and six
verified unused include removals**. The 101-row decision CSV marks this
one operation as `REVERTED`. No full-header removal was accepted solely
because the tool called an import unused. All final C++ edits are include
directives, blank lines or include ordering; no statements, declarations,
wire bytes, data layout, ownership state or executable control flow changed.

The remaining 34 Direct Include warnings are documented site by site in
[`native-clang-tidy-issue-210-direct-includes-20261127-residual.csv`](native-clang-tidy-issue-210-direct-includes-20261127-residual.csv):

| Remaining provider situation | Sites | Current disposition |
| --- | ---: | --- |
| `<chrono>` literals or full JSON type provider attribution | 25 | Retain portable direct provider; review checker limitation |
| libcurl functions with direct `<curl/curl.h>` | 4 | Retain public vendor entry point |
| Linux `rusage` with direct `<sys/resource.h>` | 3 | Do not add internal `<bits/types/...>` header |
| `clock_gettime` with direct `<ctime>` | 1 | Do not introduce conflicting deprecated-header warning |
| Incorrect unused `<nlohmann/json.hpp>` suggestion | 1 | Preserve full JSON definitions required by source |
| **Total** | **34** | **Not declared resolved or suppressed** |

## TDD, verification and code-review

This is compile-dependency hygiene without a behavior change. The
source-aligned **RED** is the 101 pre-change `misc-include-cleaner`
diagnostic sites; the **GREEN** is the complete post-fix 34-site result.
Existing public CTests remain the behavior regression owners. No
artificial regression test for an include directive was added.

- Changed-line Google `clang-format`, `git diff --check`, exact 15-file
  source-hash comparison, and no shared-header or generated-source
  modifications: PASS.
- Final Native Debug and ASan/UBSan build: PASS each.
- Focused Runtime, Decoder, Ownership, Replay, Event Encoder and Kafka
  Adapter CTest: **62/62 PASS**.
- Final complete Native Debug CTest: **213 PASS, 2 SKIP, 0 FAIL**.
- Final complete Native ASan/UBSan CTest: **213 PASS, 2 SKIP, 0 FAIL**.
- The two SKIPs are the independent real-Broker fixture tests. These
  results do **not** establish real Kafka Broker, TSan, Hosted CI,
  `verifyAll`, or Kubernetes deployment acceptance.

Per-check counts show only `misc-include-cleaner` decreased. Initial
comparison of diagnostic **text** alone falsely suggested new
`cppcoreguidelines-special-member-functions` warnings: LLVM variously
described the same unchanged header location as a `destructor`,
`default destructor` or `non-default destructor` depending on TU context.
The file, line, column and full check tag remained identical for those
warnings. After checking these identities and canonicalizing only that
wording variation, **zero newly introduced diagnostic sites** remained.
No check family was disabled and no `NOLINT` was added.

The prior standalone `abi-probe` and `default-result-asan` verification
executables were again confirmed absent. No temporary test source or
fixture was added in this batch. All unrelated worktree changes must
remain unstaged and unchanged at commit time.

## Retrospective and next steps

Two reusable lessons follow from this batch. First, a checker-suggested
provider is not necessarily a safe code change: the correct public
header can conflict with another enabled checker (`time.h`) or be less
portable than an already directly included entry point (`<bits/...>`
versus `<chrono>` and `<sys/resource.h>`). Second, warning message text
can vary across TUs without any new diagnostic identity. Compare full
location and check tag and only normalize differences that are proven to
refer to the same unchanged source site.

The follow-up risk-ranked remediation program is maintained in
[`native-clang-tidy-issue-210-remediation-20261127.md`](../../plans/archive/native-clang-tidy-issue-210-remediation-20261127.md).
Issue #210 must remain **OPEN** because neither its remaining per-site
true-positive/false-positive adjudication nor all warning remediation
is complete. In particular, the residual 855 are advisory sites, **not**
855 confirmed defects.
