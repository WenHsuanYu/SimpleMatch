# Issue #210 — B3 test and benchmark Magic Numbers, 2026-11-28

This is a local, source-aligned test-fixture-only batch on `master`, starting
from `3997b4da96dec6c6b68e4007de53f67dad3efa62`. Issue #210 stays
OPEN. No production C++, public headers, policy checks, CI, Kafka, Kubernetes
or other developers' working-tree changes are included.

## Current-source baseline and acceptance

LLVM 21.1.8 analyzed all 33 Git-tracked handwritten Native C++ translation
units with the messaging compilation database. Three generated Protobuf
compilation units were not analyzer entry points. The fresh before-scan
reported 774 unique diagnostics, 3,552 emitted owned warnings, 34 combined
check tags and 378 Magic Number unique sites: 365 in tests/benchmarks and
13 in public headers. No parser errors occurred.

The run-owned, ignored evidence root is:

`out/verification/clang-tidy-210-b3-20261128/`

It holds the Git status and source/compilation database/check-policy hashes,
both 33-TU full analyzer logs, per-check and per-site CSVs, the fix-it export,
the actual restricted `-fix` attempt, benchmark and CLI oracles, and
complete Debug and ASan/UBSan CTest logs. A unique diagnostic is identified
by `(repository-relative source, line, column, full combined check tag)`;
repeated project-header emissions across TUs count once.

The deliberately bounded B3 fixture cohort is **55 test/benchmark locations**
in these three handwritten test sources:

| Test-only source | Remediated sites | Scope |
| --- | ---: | --- |
| `matching_capacity_benchmark.cpp` | 24 | UUIDv7 fixture mask, byte shifts, order input, percentile and checksum formatting |
| `matching_capacity_envelope_test.cpp` | 16 | UUIDv7 fixture timestamp, role and serial bytes for command generation |
| `matching_kafka_fixture_publisher.cpp` | 15 | Fixture partition count, order input, command-ID width and CLI argument positions |
| **Total** | **55** | **Three private source files; no production API change** |

The complete **365-row before-source B3 disposition ledger** is
[`native-clang-tidy-issue-210-magic-b3-20261128-sites.csv`](native-clang-tidy-issue-210-magic-b3-20261128-sites.csv).
It classifies 55 sites as fixed, **11 as deliberately retained independent
validation oracles**, and **299 as deferred for later per-site evaluation**.
Deferred does not mean proven false-positive, defect, or intentional literal.
The 13 ABI-sensitive public-header positions are reserved for B4.

The complete **post-change** 33/33-TU analyzer, on the same final source
SHA-256 as the builds, completed with zero parser errors and these results:

| Full combined-check metric | Before B3 | After B3 | Delta |
| --- | ---: | ---: | ---: |
| Unique owned diagnostic sites | 774 | **719** | -55 |
| Owned diagnostic emissions | 3,552 | **3,497** | -55 |
| Combined check labels | 34 | **34** | 0 |
| Magic Numbers unique sites | 378 | **323** | -55 |
| Test/benchmark Magic sites | 365 | **310** | -55 |
| Public-header Magic sites | 13 | **13** | 0 |
| New actionable normalized findings | — | **0** | 0 |

Only the combined Magic Number check changed; every other check's unique
count is identical. Four warnings in untouched project headers appeared
with alternate special-member-function wording, but each retained its
original source path, line, column and combined check tag. These are
recorded separately from new diagnostics in
`existing-site-wording-variants.csv`. The introduced-warning CSV is empty.
The final full inventory, per-check deltas and source hashes are preserved
in the run-owned evidence directory.

The eleven reviewed retained sites are: two independent benchmark replay
checksum seeds (the original legacy seed, not the canonical FNV offset basis),
two capacity-envelope checksum implementation literals, and seven Kafka
fixture validator literals for hexadecimal/SHA and partition constraints.
These are intentionally not tied to the generator's named fixture constants.
All `EXPECT_*` and `ASSERT_*` expected values, including independently
checked UUID role bytes, stayed literal or otherwise unchanged.

## TDD RED → GREEN and fix-it assessment

The first TDD RED was the exact set of 55 diagnosed source locations.
Before editing, the standalone benchmark executable was run with one warmup
iteration, one measured iteration and a resting-order limit of two; its
public JSON recorded 150 books, 300 measured commands, 300 events, and
the measured/replayed event, serialized-event and state checksums.
The fixture publisher CLI independently recorded three error cases:
missing arguments (exit 2), incomplete validation arguments (exit 2), and
invalid Open Barrier protobuf (exit 1). No live Broker was used.

The 33-TU Magic-only `--export-fixes` emitted 558 diagnostics and **zero
replacement-bearing fix-its**. A real, single-source, line-filtered
`clang-tidy -fix` also changed **zero bytes**; before and after SHA-256
were identical. Every B3 change was therefore an explicit, manually
reviewed private `constexpr` replacement, not an automated fix. No
blanket `NOLINT`, analyzer-policy change or broad formatting was applied.

The 3/3 source-scoped Magic-only GREEN scan confirmed **66 → 11** unique
Magic Number sites in the touched files, exactly clearing the chosen 55.
Changed-line Google `clang-format` and `git diff --check` passed.
No new permanent tests or temporary repository tests were introduced
for a refactor that does not change behavior.

After rebuilding, the benchmark JSON had exactly the same fixed business
fields, entire deterministic-checksum JSON and integrity JSON as the
pre-edit executable. All three fixture CLI error codes, stdout and stderr
were byte-for-byte identical to the pre-edit values. Runtime measurements
such as latency, throughput, RSS and CPU affinity were intentionally not
used as deterministic regression oracles.

## Native verification and review

Both full current-source Native builds compiled successfully with messaging
enabled. The Debug and ASan/UBSan complete CTest runs each contained
**215 tests: 213 PASS, 2 SKIP, 0 FAIL**. The two existing Broker-dependent
skips were:

- `RdkafkaCppApiBrokerTest.PreservesBinaryRecordAndCommittedOffsetAcrossAdapters`
- `RdkafkaCppApiBrokerTest.RejectsPendingTransactionalOffsetAndRecoversFromCommittedNext`

The capacity-envelope GTest executable is deliberately
`EXCLUDE_FROM_ALL` and not registered in default CTest because of its
resource-intensive profiles. Its target was therefore explicitly built
in both configurations; **Debug 5/5 PASS and ASan/UBSan 5/5 PASS** for its
five enabled tests, with the 150-book/4,096-per-side high profile remaining
disabled. Both builds independently reproduced 150 books, 307,201 accepted
commands, 307,200 resting orders, 300 expected rejections and the exact
same command, record and state checksums. These are direct executable tests,
not included in the ordinary 215-case CTest totals.

The actual Broker, TSan, Hosted CI and deployed Kubernetes environments were
not exercised. Source-only fixture refactoring is not evidence of their
runtime correctness. Existing Matching, Lease, deterministic replay,
Kafka ACK-before-commit, UUIDv7 and wire contracts were not edited.
The pre/post sets of exported strong symbols for
`libsimplematch_matching_ingress.a` (679) and
`libsimplematch_matching_messaging.a` (45) were identical.

The two independent `/code-review` axes inspected the three C++ diffs
against the fixed HEAD and the complete 365-row ledger. Standards covered
repository conventions, exact numeric types and Fowler smells; Spec checked
Issue #210, independent test oracle retention and the fixture/public contract
boundaries. Both found the same P2 documentation error: two ledger cells
named `kBenchmarkChecksumPrime` although the real source defines
`kChecksumPrime`. The CSV and run-owned plan were corrected, every one
of the 55 referenced source names was checked programmatically, and both
reviewers independently confirmed **P2 resolved; no remaining P0/P1/P2**.
Neither reviewer edited source or ran builds.

## Retrospective and remaining work

1. The analyzer cannot choose good domain names or distinguish fixture data
   from assertions. The 558 Magic-only emissions produced zero fix-its; the
   safe approach is semantic triage with explicit retention, not blanket
   removal of test literals.
2. A source-independent benchmark checksum/CLI oracle catches mistakes
   that a lint GREEN cannot, especially changes to UUID byte layout or
   CLI argument indexing. These run-owned comparisons are useful without
   creating tests coupled to implementation constants.
3. The independent reviewers found a CSV constant-name mismatch before
   commit. Subsequent ledger generation should resolve every `named_constant`
   against its current source and fail closed on an unresolved name.
   The present run added this pre-commit check rather than modifying
   analyzer policy or introducing new permanent test infrastructure.
4. `ctest` reports 100% of *runnable* tests passed, but the two Broker tests
   are still SKIP, not PASS. Live Kafka transaction correctness was not
   established by this batch.
5. Full analyzer source hashes must be frozen **after** changed-line format,
   so before/after diagnosis and final test evidence refer to the same
   source revision. Warnings at shared header sites must be deduplicated
   by exact path, line, column and full check tag.
6. The standard full CTest suite does not discover the opt-in
   `matching_capacity_envelope_test.cpp` executable. The first validation
   pass therefore missed direct runtime coverage of 16 changed fixture
   positions. Examining target ownership, explicitly compiling both
   `EXCLUDE_FROM_ALL` builds, and running all five safe enabled tests in
   each configuration corrected the omission. Future B3 planning must
   inventory CMake target inclusion, not infer coverage from CTest totals.
7. A first `git clang-format` invocation passed three paths through one
   Zsh scalar; no word splitting occurred, and the tool incorrectly appeared
   to have nothing to format. A separate explicit-path
   `git clang-format --diff HEAD -- <files>` exposed the missing changes.
   The formatting operation was repeated with three explicit arguments,
   and a fresh diff confirmed zero changed-line formatting debt.
   The full analyzer and both complete test configurations, including
   opt-in envelope coverage, were rerun on the final formatted source.

Follow-on batches should select fixture setup from
`matching_partition_runtime_driver_test.cpp`, event-encoder tests, replay
tests and concurrent supervisor scenarios **only after independently
classifying each expected value**. B4's 13 public-header sites require ABI
and dependent-caller review. No B3 reduction alone closes Issue #210:
unreviewed advisory diagnostics still need documented disposition.
