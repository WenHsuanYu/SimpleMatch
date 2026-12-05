# Issue #210 — B3 deferred test Magic Numbers, 2026-11-28

This batch follows local `master` commit
`4e62d89004b08169f0a4c55766ace1bdbd18c49d`. It adjudicates all
**299** test/benchmark Magic Number sites which were recorded as
`DEFER_NOT_YET_ADJUDICATED` after the first B3 fixture batch. The owning
Issue #210 remains OPEN. None of the unrelated service, CDC or Kubernetes
working-tree changes belong to this batch.

## Requirements and fresh baseline

The fixed-point requirements are
[`docs/reference/native-static-analysis.md`](../../reference/native-static-analysis.md),
[`AGENTS.md`](../../../AGENTS.md) and
[`native-clang-tidy-issue-210-remediation-20261127.md`](../../plans/archive/native-clang-tidy-issue-210-remediation-20261127.md).
Retain ABI, Matching, Kafka ACK-before-commit, Lease fencing, deterministic
replay, SPSC rings, independent test expectations and existing wire bytes.
No blanket `NOLINT`, analyzer configuration changes, generated Protobuf
edits, new test-only production abstraction, deployment or push is allowed.

Fresh LLVM clang-tidy 21.1.8 source-aligned report on all **33/33 Git-tracked
handwritten Native C++ translation units** (excluding generated Protobuf
analysis entry points) confirmed the initial **719 unique diagnostic sites,
3,497 owned emissions, 34 combined check tags, 323 Magic Number sites**:
310 tests/benchmark and 13 public-header sites. Zero parser errors.
The source/policy/compilation database SHA-256, original Git status, full
analyzer logs, normalized diagnosis CSVs and runtime comparisons are under:

`out/verification/clang-tidy-210-b3-deferred-20261128/`

All 299 deferred old exact path/line/column/full-tag identities were
re-confirmed against the *current* source before any source edit. This
is not inferred from the earlier B3 ledger. The baseline Debug full CTest
also passed its runnable tests; two real-Broker integration tests SKIP.
The complete Magic-only 33-TU `--export-fixes` emitted 503 warnings but
proposed **zero source replacements**. No automatic fix or blanket
suppression was performed.

## 299 exact-site adjudications

The reviewable 299-row decision ledger is
[`native-clang-tidy-issue-210-magic-b3-deferred-20261128-sites.csv`](native-clang-tidy-issue-210-magic-b3-deferred-20261128-sites.csv).
Every row preserves the original source line and diagnostic literal, its
test/helper context and a specific reason for its outcome. Three disjoint
test-owner triages selected **129** test-owned data-generation, ring-capacity,
allocation, UUID, encoding and bounded-workload sites for a value/type
preserving `constexpr` replacement. Another **170** are explicitly retained:
they expose Kafka replay offsets, ACK/commit sequence, Lease/concurrency
clock boundaries, adversarial inputs or independent wire expectations.
They are not labelled unresolved or false-positive merely to reduce totals.

| Test source group | Previously deferred | Named candidates | Reviewed retained |
| --- | ---: | ---: | ---: |
| Partition runtime driver | 152 | 47 | 105 |
| Event encoder, runtime, replay coordinator | 81 | 29 | 52 |
| Nine other Native test files | 66 | 53 | 13 |
| **Total** | **299** | **129** | **170** |

Final retained-site disposition totals are: 114 concrete Kafka offset,
replay or publication-sequence examples; 35 Lease/concurrency time-boundary
cases; seven adversarial inputs; six independently specified
protocol length/hex-encoding checks; six Open Barrier protocol-value
examples; one event-order oracle; and one explicit bounded test-run limit.
No row remains `DEFER_NOT_YET_ADJUDICATED`. The original source
path, line, column, diagnostic literal and owning test context are
preserved in each ledger row.

The previous first-B3 wave's 11 deliberately retained checksum/validator
sites remain untouched. All 13 public-header Magic Numbers belong to
the separate B4 ABI-sensitive cohort and were not edited here.

### Final source-aligned 33-TU results

The full 33/33-TU analyzer ran after the actual Google changed-line
format and on the same final source SHA-256 as both CMake configurations.
The final result is:

| Combined-check metric | Before | After | Difference |
| --- | ---: | ---: | ---: |
| Unique owned diagnostic sites | 719 | **590** | -129 |
| Owned warning emissions | 3,497 | **3,368** | -129 |
| Combined check tags | 34 | **34** | 0 |
| Magic Number sites | 323 | **194** | -129 |
| Test/benchmark Magic sites | 310 | **181** | -129 |
| Public-header Magic sites | 13 | **13** | 0 |
| New actionable normalized findings | — | **0** | 0 |

All non-Magic combined-check counts are unchanged. Four untouched
header `cppcoreguidelines-special-member-functions` messages have
wording-only variants at their *original* path/line/column/tag identities;
they were not counted as introduced source warnings. The separate
`existing-site-wording-variants.csv`, empty
`introduced-normalized-warnings.csv`, final source hashes, after-site
and per-check CSVs prove this distinction.

The independent test-only Magic scan covered all 17 handwritten
test/benchmark TUs and confirmed **310 → 181**. Comparing the
per-source diagnostic *literal messages* against the frozen 33-TU
before-scan proved that **exactly the 129 selected sites cleared**,
while the complete 181 original retained warning identities survived
unchanged (including the earlier B3 wave's 11 retained sites).

## RED → GREEN, behavior and verification

RED is the frozen current-source 33-TU diagnostic baseline, including all
299 test-site identities. GREEN uses the original test suite's independent
public seams: Matching order/event generation and replay, Kafka input
publication and committed offsets, Lease/fail-closed timing, ring/capacity,
memory proxy and deterministic checksum observations. Since this is a
behavior-preserving test-only naming change, no new implementation-coupled
regression test was added. Meaningful expected values in test assertions
continue to be independent of production constants and fixture generators.

The local test inputs and numeric literal types are preserved using
translation-unit-private or narrow local `constexpr auto`. The source
modification is limited to 13 `matching-engine/tests/*.cpp` files.
Production headers, matching/adapter code, Kafka offsets, fixture wire
representations, lease owner generation and ABI are unchanged.

Both **Debug and ASan/UBSan** complete messaging-enabled Native builds
compiled, and each full CTest pass covered **215 cases: 213 PASS,
two Broker-only SKIP, zero FAIL**. The two existing skips are
`RdkafkaCppApiBrokerTest.PreservesBinaryRecordAndCommittedOffsetAcrossAdapters`
and
`RdkafkaCppApiBrokerTest.RejectsPendingTransactionalOffsetAndRecoversFromCommittedNext`.
They are SKIP, not PASS; neither a Broker nor live Kubernetes was used.

Because `matching_memory_envelope_test.cpp` is `EXCLUDE_FROM_ALL` and
not a normal CTest target, its executable was explicitly built in both
Debug and ASan/UBSan. Each executed **5 PASS and 1 SKIP**: the full
constructor profile requires an explicit opt-in and resource bound.
The disabled four-million-node proxy profile was not invoked. The
one-off test output and executable evidence remain in the ignored
run-owned directory; no temporary test source was added.

Strong exported symbol identities of the Native ingress static library
(679) and messaging static library (45) were checked against the prior
frozen baseline: no additions or removals. No public header or
production translation unit changed. The final 13-source diff was
formatted with explicit file arguments (not a single unsplit Zsh
scalar), and `git clang-format --diff HEAD` plus `git diff --check`
showed no remaining formatting or whitespace issues.

## Code review and retrospective

The independent `/code-review` Standards and Spec axes each inspected
all 13 test-source changes against fixed HEAD and the 299-row
disposition ledger. **Both report no P0, P1 or P2 findings.**
Standards confirmed named-constant scope, type-preserving conversions,
correct constructor parameter meanings, unchanged ABI and no new
suppression; Spec independently checked the 299 original exact
source identities, the expected-value oracles, Offset/ACK and
Lease boundary tests, encoder golden fixtures and 129-vs-170 scope.
These were read-only reviews; their conclusions do not substitute
for the actual Debug/ASan tests and post-scan above.

Retrospective items:

1. **Semantic adjudication outranks warning elimination.** The analyzer
   flags equally the source-side `32` for a bounded ring and the test's
   literal Kafka commit offset or clock deadline. Combining those
   opposite roles into one named fixture is a tautological-test risk.
   A defensible ledger must explicitly distinguish semantic test oracles
   and sequential inputs from reusable setup capacities.
2. **Full CTest omits resource-profiling targets.** Inspect
   `EXCLUDE_FROM_ALL` and explicit opt-in requirements. Build and run the
   safe memory profile independently, while keeping high-load approval
   gates and historical artifacts intact.
3. **Clang-tidy fix-it availability is not a safety criterion.** The
   Magic-only export proposed zero replacements. Review every hand
   replacement's type and value, then verify changed-line Google format
   and full current-source tests; never blanket-suppress diagnostics.
4. **Use one frozen source manifest per final analyzer and test run.**
   Do not promote results from an earlier unformatted source tree.
   Deduplicate emitted header repeats with exact
   `(path, line, column, combined check tag)` identities. Numeric counts
   must distinguish unique sites, repeated emissions and test-run skips.
5. **The old 299-site unresolved bucket was not a finding disposition.**
   This wave records a concrete decision for every one of those sites.
   Retained numeric examples should be revisited only if a distinct,
   stronger behavioral oracle is supplied, not to improve a linter metric.

Actual Broker, TSan, Hosted CI and Kubernetes acceptance were not run.
Issue #210 remains OPEN pending the rest of its per-check triage program.
