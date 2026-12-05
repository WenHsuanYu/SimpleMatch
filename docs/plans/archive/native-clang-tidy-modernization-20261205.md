# Native clang-tidy modernization — 2026-12-05 (historical)

Related: [Issue #210](https://github.com/WenHsuanYu/SimpleMatch/issues/210),
[ADR-0021](../../adr/0021-native-clang-tidy-baseline.md),
[prior remediation plan](native-clang-tidy-issue-210-remediation-20261127.md).

Status: Completed. Issues #209, #210 and #214 are closed/completed. The published source and policy commits are 618c9582 and de4c1f05. The risk dispositions and verification below are source-bound historical evidence, not a new deployment or clean-source PASS. Current governance is [ADR-0021](../../adr/0021-native-clang-tidy-baseline.md) and the [Native static-analysis reference](../../reference/native-static-analysis.md).

## Scope and acceptance

The approved work is a behavior-preserving C++20 modernization under the
approved clang-tidy policy, not a deployment. Retain the existing CI
advisory entry point, approved check scope and independent test oracles.
Use the current master worktree only; preserve unrelated WIP. Do not
change wire formats, public signatures, aggregate/enum layouts, Kafka
ACK-before-commit, deterministic replay, Lease fencing, SPSC ordering,
allocation budgets, or exception/fail-closed behavior to silence diagnostics.

For source remediation, each accepted batch must:

1. Capture the same enabled checks, LLVM version, compilation database
   identity, owned source hashes and exact 33-TU coverage. Generated and
   vendor sources are not edit destinations.
2. Export fix-its before source edits. Review complete replacement groups,
   including header destinations, exact offsets and overlap; apply only
   proven equivalent changes. No global `-fix`, `-fix-errors`, reformat,
   blanket suppressions or unilateral policy exclusions.
3. Verify a failing diagnostic or relevant behavioral test before the
   edit; use a new regression test for a confirmed behavioral defect, not
   a redundant test that reproduces an already covered invariant.
4. Build current sources and run the owning focused and non-broker Native
   CTest suites; do not connect tests to canonical/shared Kafka. Confirm
   public signatures/layout, ownership and hot-path costs where affected.
5. Re-run the current analyzer and distinguish deleted, unchanged, moved
   and introduced diagnostic identities. Reject new actionable findings
   or unexplained diagnostic regressions; review justified differences in
   locations, wording or duplicate emissions rather than requiring exact
   emission equality as a quality gate.
6. Review the final diff separately for specification/behavior and for
   coding standards/security. Record unresolved findings and evidence
   limitations. Do not claim full Local or hosted acceptance.

Issue #210 is a risk-based advisory disposition, not a zero-warning
requirement. Review confirmed or plausible high-risk findings individually;
group equivalent, lower-risk findings by rule and contract, with
representative source locations, rationale and explicit unresolved status.
Keep behavior, correctness and safety gates intact. A justified retained
advisory finding does not require a source change. The approved test-only
complexity exclusion is a policy decision, not a claim that those tests
are mechanically simpler; production keeps its threshold of 25.

For this policy change, compare the effective check sets in both scopes
and prove the scoped complexity behavior with a positive and negative
fixture. Retain correctness diagnostics and compiler-error failure in
strict and advisory modes. Re-run the exact 33 first-party TUs with the
same LLVM and compilation database, verify source/config fingerprints,
and distinguish the approved exclusion from other diagnostic changes.
Close #210 only after individual disposition of confirmed or plausible
high-impact residual risks, with source, rationale, evidence, severity
and responsible follow-up for deferred work. Grouped dispositions must
not hide high-risk outliers; no unresolved unaccepted high-impact risk
or unaddressed confirmed material defect qualifies for closure.

## Risk-ranked rule classification

The prior ADR scan (LLVM 21.1.8, new policy) observed 762 distinct warning
sites and 1,347 emissions. A fresh source-aligned export supersedes these
counts for implementation. A warning count is not a defect count, and
the presence of a fix-it is not proof of semantic equivalence.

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

## Source-aligned baseline and per-rule disposition

LLVM 21.1.8, 33/33 tracked handwritten TUs, 1,347 emissions, 762 unique
locations, 28 check tags, zero analyzer errors. The baseline source hashes
and compilation database were stable. The evidence directory is
`out/verification/native-clang-tidy/modernize-20261205-wlez2f92/`.
It contains the complete raw log, per-site ledger, exported YAMLs, and
105 distinct replacement proposals (including mutually exclusive notes).
The numbers below are unique locations, not defect counts; production
includes owned headers. The disposition is a cohort-level execution plan,
not an individual verdict for every residual source site.

| Check | Production | Tests | Replacements | Disposition |
| --- | ---: | ---: | ---: | --- |
| readability-magic-numbers | 42 | 376 | 0 | Name domain invariants with exact types; retain independently readable oracle values. Prior B3 decisions still matter. |
| bugprone-unchecked-optional-access | 5 | 155 | 0 | Batch A: all production sites have existing proof, add local guards/snapshot; review each test's fatal GTest assertion before editing. |
| readability-function-cognitive-complexity | 9 | 50 | 0 | Decompose only around proven seams; do not split state machines just for score. |
| readability-redundant-member-init | 14 | 9 | 23 | Review C++20 atomic and thread-id default initialization; preserve explicit initial state, prefer intentional false/zero/nullptr when clarifying meaning. Separate shared-header wave. |
| cppcoreguidelines-special-member-functions | 15 | 4 | 0 | Review RAII and intentionally nonmovable types; deleted/defaulted functions can alter overload selection. |
| performance-unnecessary-value-param | 8 | 8 | 41 | No bulk edits. Review copy ownership, forwarding, lifetimes and public signatures; test-local read-only helpers are candidates. |
| concurrency-mt-unsafe | 2 | 10 | 0 | Examine startup-only getenv/CLI exit relative to thread creation and environment mutation; no global locking workaround. |
| cppcoreguidelines-no-malloc | 0 | 8 | 0 | Allocation instrumentation in matching_core_allocation_test.cpp; preserve actual allocation oracle. |
| bugprone-easily-swappable-parameters | 4 | 1 | 0 | Consider private strong types only with existing caller/order tests; public redesign not approved. |
| cppcoreguidelines-pro-type-member-init | 5 | 0 | 5 | Adding zero initialization to IDs/offsets changes default-state semantics; investigate construction contracts first. |
| bugprone-unused-return-value | 3 | 1 | 0 | Audit signal installation failure handling and deliberate libcurl/librdkafka header ownership transfers. Do not introduce new failure behavior without a contract test. |
| cppcoreguidelines-pro-type-union-access | 0 | 3 | 0 | Review OS/resource measurement boundary and active member; no representation rewrite just for lint. |
| bugprone-empty-catch | 2 | 1 | 0 | Best-effort failure reporting/cleanup scopes require separate error-handling review; do not allow secondary errors to mask original failure. |
| readability-convert-member-functions-to-static | 3 | 0 | 9 | Defer signature/API/member-pointer changes (artifact loader/encoder and other methods). |
| bugprone-suspicious-stringview-data-usage | 1 | 2 | 0 | Production from_chars passes a bounded end pointer, not a C-string; review test counterparts independently. |
| cppcoreguidelines-avoid-non-const-global-variables | 1 | 2 | 0 | Signal flag and allocation instrumentation; review lifetime and signal safety separately, not cosmetic const. |
| bugprone-implicit-widening-of-multiplication-result | 1 | 2 | 10 | Batch A: use verified SHA-256 length and wide compile-time array extent; reject ambiguous/invalid casts from alternatives. |
| performance-move-const-arg | 2 | 0 | 4 | Batch A: apply both fix-its after proving CoreCommand is trivially and nothrow copy/move constructible. |
| readability-avoid-nested-conditional-operator | 1 | 1 | 0 | Review decision precedence; use clear conditional control flow only if equivalent. |
| modernize-use-integer-sign-comparison | 1 | 1 | 7 | Batch A: accept production fix; test fix-it has extra parentheses, repair manually. Retain negative index checks. |
| modernize-avoid-c-arrays | 2 | 0 | 0 | Disruptor dynamically sized RAII atomic array; fixed std::array cannot express runtime ring capacity. Retain absent a measured and tested alternative. |
| readability-make-member-function-const | 1 | 0 | 2 | Review wait_for_work signature and private synchronization; not an automatic ABI change. |
| google-build-using-namespace | 0 | 1 | 0 | Benchmark-local namespace imports; scope explicit imports if readability improves, no global formatting pass. |
| readability-inconsistent-declaration-parameter-name | 1 | 0 | 2 | Mechanically safe declaration names; independent header-wide compile validation required. |
| cppcoreguidelines-pro-type-const-cast | 1 | 0 | 0 | librdkafka payload boundary; verify copy flag and lifetime, avoid API redesign or extra copies. |
| cppcoreguidelines-pro-type-reinterpret-cast | 1 | 0 | 0 | SHA-256 byte boundary (existing scoped FFI review); verify no invalid access, not a bulk cast rewrite. |
| cppcoreguidelines-missing-std-forward | 1 | 0 | 0 | Repeated traversal visitor is intentionally invoked as an lvalue; forwarding on every invocation can alter ref-qualified behavior. |
| readability-ambiguous-smartptr-reset-call | 1 | 0 | 2 | Batch A: accept sole note fix, explicitly call pointee reset without releasing ownership. |

## Batch A — reviewed low-risk mechanical and local proof changes

Selected four actual fix-it groups (nine byte replacements, four .cpp
destinations) from the exported YAML and verified source hashes, destinations
and nonoverlap. Applied only those with clang-apply-replacements; no format
option. The preview of another suggested replacement in
disruptor_sequencing_test.cpp contained an extra closing parenthesis, so its
entire group was excluded and the equivalent C++20 comparison written by hand.
The widening check included competing fixes, including an unqualified
size_type; the reviewed solution uses the already verified hex length and
a size_t operand for the fixed 200-element test array.

The local Optional guard changes preserve the existing failure precedence
and exact reason: Lease clock validation still runs first and performs its
existing self-fencing; baseline recovery still validates before replay,
and its defensive branch uses the same range-invalid failure reason; the
committed-offset getter is sampled once after the existing open-barrier
guard. The source of the earlier warnings is missing local proof of these
preconditions, not a demonstrated reachable null dereference. No new
public signature, enum, wire format, ownership transfer, sequencing, or
allocation contract changed.

Existing binary pre-edit non-broker CTest: 233/233 passed. Current-source
full-native-dev build succeeded and current-source CTest: 233/233 passed,
zero failed or skipped within this explicitly non-broker scope. A temporary
C++20 compile-time proof established trivial/nothrow copy/move properties
of CoreCommand and representative signed/unsigned boundary equivalence.
An isolated, current-source ASan/UBSan configuration (with messaging enabled,
existing vcpkg dependencies, and no new dependency installation) configured
and built successfully. Its non-broker CTest run also passed 233/233 tests,
with zero failures or skips. The isolated build was cleaned up after testing;
the configuration, build and CTest logs and JUnit result are retained in the
evidence directory. Two real-broker tests were excluded from both suites
by name, not counted as passed.

## Batch A — full analyzer comparison

LLVM 21.1.8, identical configuration and compilation-database SHA-256,
33/33 exact owned TU coverage, both invocations exit 0 with zero analyzer
errors. Source and database hashes remained stable during both scans;
comparison of the two source ledgers shows exactly the nine intended .cpp
changes. The original database was not modified. Both runs used the same
temporary removal of three GCC module-related flags and identical header
filter and advisory warnings-as-errors override.

| Metric | Baseline | After Batch A |
| --- | ---: | ---: |
| Warning emissions | 1,347 | 1,332 |
| Distinct sites (path, line, column, check) | 762 | 747 |
| Distinct diagnostic tuples (including message) | 768 | 753 |
| Check tags with findings | 28 | 24 |
| Unchecked Optional access | 160 | 155 |
| Implicit widening of multiplication result | 3 | 0 |
| Magic numbers | 418 | 416 |
| Move of trivial/const argument | 2 | 0 |
| Integer sign comparison | 2 | 0 |
| Ambiguous smart-pointer reset call | 1 | 0 |

All other rule counts are unchanged. The normalized diagnostic multiset
comparison has no additions. Independent exact line mapping verifies the
pre-edit changed source bytes against the captured hashes and current bytes
against the after hashes. All 753 remaining message-bearing tuples match
unchanged baseline lines, with **15 removed tuples and zero new or changed
locations**. Evidence: `after-summary.json`, `after-sites.json`,
`line-mapped-comparison.json`, raw `after.log`, and the two source ledgers
in the run-owned evidence directory. No broad suppression or policy change
was used to achieve this result. All five production Optional findings are
gone; 155 test findings remain subject to per-site triage. The 747
remaining sites overall are not all defects and have not all been adjudicated.

## Source-specific risk dispositions

The locations below refer to the exported pre-edit baseline; use the raw
ledger for precise post-edit line mapping. Unlisted residual sites remain
UNVERIFIED, not silently suppressed.

| Representative site | Disposition and rationale |
| --- | --- |
| partition_ownership_permit.cpp:180/181/190; partition_recovery.cpp:269; partition_replay_coordinator.cpp:590 | Existing guards prove engagement but analyzer cannot infer interprocedural/repeated-getter proof. Batch A makes the local proof explicit without changing fencing or replay outcomes. |
| matching_runtime_supervisor.cpp:64; matching_capacity_benchmark.cpp:178; matching_kafka_fixture_publisher.cpp:175 | TOOL_FALSE_POSITIVE for missing string termination: from_chars receives both first and last addresses; no NUL-based read. |
| kubernetes_lease_ownership_adapter.cpp:106; matching_kafka_fixture_publisher.cpp:390 | INTENTIONAL: smart pointer release transfers header-list ownership to the already adopted libcurl head or successful librdkafka enqueue. Do not replace with reset/free. |
| matching_main.cpp:427/428 | CONFIRMED missing signal-registration return check; actual failure path not reproduced. A separate testable startup-failure policy is needed instead of silently changing startup semantics in a refactor. |
| matching_main.cpp:597/601; matching_messaging_adapter_test.cpp:711 | INTENTIONAL best-effort secondary error reporting/transaction abort; retain original failure and no exception escaping a noexcept deleter. |
| matching_main.cpp:90/455; broker fixture tests and opt-in envelope tests | Read configuration before use, with no project environment mutation observed; thread-safety across every vendor dependency is UNVERIFIED. Preserve actual startup and explicit fixture opt-in. |
| matching_capacity_benchmark.cpp:196 | INTENTIONAL CLI help exit. Replacing with ordinary return requires ownership/control-flow review. |
| disruptor.hpp:216/278 | INTENTIONAL runtime-sized std::unique_ptr atomic array, not an unmanaged C array; preserve storage and lock-free indexing. |
| matching_core_allocation_test.cpp:36/66/144/148/152/156/188/193 | INTENTIONAL global allocation instrumentation; replacing allocation functions with containers can invalidate the zero-allocation oracle. |
| matching_capacity_benchmark.cpp:266; matching_capacity_envelope_test.cpp:597; matching_memory_envelope_test.cpp:148 | INTENTIONAL OS-provided rusage layout; getrusage success precedes reading ru_maxrss. |
| rdkafka_runtime_adapter.cpp:609 | INTENTIONAL C++ vendor mutable-pointer requirement under RK_MSG_COPY; no ownership or payload mutation is introduced. |
| partition_replay_coordinator.cpp:106 | INTENTIONAL byte-view conversion at SHA-256 C API boundary; exact length and output buffer retained. |
| partition_recovery.cpp:53 | INTENTIONAL repeated visitor invocation as an lvalue; blindly std::forward-ing can change ref-qualified dispatch. |

These are source-level assessments, not a security audit of OpenSSL,
libcurl, librdkafka or the host libc. No new suppression was inserted,
and no high-load, broker or deployment test was executed.

## Batch A review and retrospective

- Specification and behavior: all nine changed C++ files contain only local
  implementation or test-helper changes (no header or public declaration
  edits). The signed comparisons retain negative guards and the same bounds;
  the recovery and Lease guards retain the existing failure reason and
  order; the smart-pointer expression retains the same pointee and ownership;
  the SHA-256 reserve capacity and independent test oracle are unchanged.
  The two command transfers retain trivial value semantics. No performance
  measurement or full-system equivalence proof is claimed.
- Coding standards and security: the reviewed changes are valid C++20, use
  explicit local lifetime/precondition proofs and preserve RAII, fixed buffer
  sizes and existing failure handling. The diff introduces no shell or SQL
  construction, credential handling, filesystem access, permission changes,
  new dependencies, or weakening of authentication or failure defaults.
  The remaining signal registration return checks are prioritized for a
  separately specified, tested failure policy. No full dependency or
  application-security audit is claimed.
- Next work: review source locations individually, beginning with P0 error
  handling and Optional cases (including assertion-dominated test access),
  then mechanically safe declaration names and private helpers; review
  shared-header, special-member and lifetime changes separately. Preserve
  explicit initialization and independent literal oracles when they carry
  meaning; do not conflate remaining diagnostics with confirmed bugs.
- Lesson: exported replacements can be contradictory or invalid. Preserve
  the rejected preview and apply only independently reviewed complete groups;
  re-run the analyzer after each batch rather than relying on fix-it counts.

## Batch B — target 50 additional distinct sites

Acceptance: start from the committed Batch A baseline of 747 sites; remove
at least 50, introduce no new sites (including line-mapped comparison), and
keep the same configuration, exact 33-TU coverage and compilation database
identity. Build and run the current-source Native non-broker suite and
ASan/UBSan suite. Do not modify signatures, object representation, wire
bytes, numeric results, startup error codes, test expectations or the
ordering of ownership, matching, replay and publication operations.

Prioritize `clang-tidy -fix` on selected source files and only the two
pre-reviewed checks: redundant member initialization and inconsistent
declaration parameter names. Exported groups cover 23 C++20 atomic/thread-id
initializers and one declaration (25 byte replacements); C++20 atomic
default construction value-initializes its underlying value, and default
thread IDs represent no thread. Retain non-default initial state, scalar
initializers and all memory-order operations. Parameter names do not affect
the function type. Do not adopt proposed public value-to-reference or
stop-token ownership changes. Fill the remaining gap via exact, meaningful
production constants or equivalent fixed-position checks; do not invent
test constants to conceal an independent expected result. The pre-edit
preview and all logs belong to the run-owned evidence directory
`out/verification/native-clang-tidy/batch-b-20261205-xnlhq4k6/`.

Batch A was committed as `c9363176` before Batch B. The archived Batch A
after-scan is the Batch B before-scan: every recorded owned source/config
hash and the original full-native-dev database SHA-256 matched exactly.
No generated or vendor sources were edited. Nine scoped sequential
`clang-tidy-21 --fix --fix-notes` invocations (only the two approved checks)
produced exactly the nine files and 25 byte-range replacement operations specified
by the approved preview (24 diagnostic locations). The probe compiled
and ran the C++20 atomic bool, size_t, int64_t and pointer default-value
equivalence and default thread-ID check.

The additional manual wave eliminated 28 production magic-number locations:
binary radix and hex nibble operations, UUID separators and venue length,
timestamp separator, hash integer byte ordering, SHA-256 hex encoding,
Lease default and name format, process exit/argument codes and backoff
multiplier. These are private constants with preserved operand types or
equivalent constant indexes, not changed protocol/configuration values.
Test assertions and independent expected values remain untouched.

Performance review rejected an initial ranges::find/all_of UUID rewrite:
GCC 15.2 `-O2` representative assembly retained loops where the original
used fixed comparisons. The final variant uses named positions with the
original short-circuit comparison sequence and unchanged sizes. Its
representative optimized read predicate is identical; the write predicate
is branchless with fewer instructions in the probe (not a full throughput
measurement). The candidate-only analyzer invocation was explicitly
interrupted, and its incomplete coverage and preliminary test logs are
retained with the `discarded-range-candidate-` prefix, not used for final
acceptance. The final-source analyzer and test runs were restarted.

Before/after compiler probes independently verified size, alignment,
aggregate, standard-layout, trivial-copy and default-construction traits
for nine selected types (including MatchingRuntime, its supervisor,
LeaseFencedPartitionOwnershipPermit and both sequence-barrier types).
The static factory has the same function-pointer type. The final-source
Debug build and non-broker CTest passed 233/233. CLI probes verified
invalid-argument exit 2 and five readiness/liveness scenarios using only
run-owned status/metrics files; no broker or deployed environment accessed.

### Batch B final acceptance

LLVM 21.1.8, exact 33/33 handwritten translation units, identical original
compilation-database SHA-256 and check configuration; the source/database
hashes remained stable throughout the final scan. Both final builds and
CTest suites succeeded, including ASan/UBSan with existing dependencies
and messaging enabled. Each suite passed 233/233 non-broker tests, zero
failed/skipped; the two real-broker tests were deliberately excluded.

| Metric | Batch A final / Batch B baseline | Batch B final |
| --- | ---: | ---: |
| Warning emissions | 1,332 | 1,137 |
| Distinct path/line/column/check sites | 747 | 695 |
| Redundant member initialization | 23 | 0 |
| Inconsistent declaration parameter name | 1 | 0 |
| Magic numbers | 416 | 388 |
| New/changed diagnostic locations | — | 0 |
| Analyzer errors | 0 | 0 |

The 52-site reduction exceeds the 50-site target (24 automatic and 28
manual); all other check counts are unchanged. Exact source line mapping
from the SHA-verified committed baseline confirms zero new or changed
message-bearing diagnostic locations, not merely a lower aggregate count.
The three check tags account for all 52 removed tuples. The 695
residual sites remain tracked for per-site adjudication in Issue #210.
Retain `after-summary.json`, `after-sites.json`, raw analyzer log, source
ledgers, approved YAML/preview, type/assembly probes and both JUnit
reports in the run-owned evidence directory.

**Specification review:** public function types, member types and layout,
atomic initial values and memory orders are unchanged under the project's
C++20 contract. The UUID, digest, venue, timestamp, Lease default/name,
argument and exit-code constants preserve their original values and
comparison order. Test oracles, wire serialization, allocation patterns,
Kafka ACK-before-commit, Lease fencing, replay and SPSC sequencing were
not redesigned. The ABI probe covers the selected types, not a universal
binary-compatibility or throughput certificate.

**Standards/security review:** no source-level suppressions, policy,
severity, dependencies, new file access, credential processing, injection
surface or permission changes. Remaining signal registration failure
handling and low-level boundary warnings require separately scoped
review; no confirmed defect was concealed by the fix batch. The working
tree retains unrelated WIP. No hosted or complete local verification,
real broker test, deployment, or push was performed.

**Retrospective:** preflight every FixIt before using `--fix`; reject
potentially API-changing value/reference transformations. Local optimized
assembly checks can falsify assumptions about apparently equivalent
hot-path refactors. Use the simpler fixed comparison when it retains
the original operation and avoids an unnecessary loop. Re-run all
applicable verification after revising a candidate; do not use obsolete
test or analyzer results as evidence for the final source.

## Batch C — target 75 additional distinct sites

Batch B was committed as `cff4101b`. The Batch B after-scan is the new
baseline (695 sites; all owned source/config hashes and the original
database SHA-256 matched). Acceptance: at least 75 removed sites, zero
new/changed diagnostic locations, exact 33-TU analysis with unchanged
checks, both current-source non-broker Native and ASan/UBSan suites.
No production API/ABI, wire, protocol, ordering, oracle, assertion,
timeout, capacity or fixture offset value may change.

Review the remaining automatic proposals first: only eight test-local
stop-token parameter/call fixes in disruptor_sequencing_test.cpp are
eligible. The four read-only jthread callbacks only inspect the token
within invocation; the four single-use callback-local tokens can move
into the existing by-value function, with no subsequent use or escape.
Reject public value/reference, special-member, and default-state edits
without separately established contracts. Then name the repeated
fixture input/output ring capacity arguments (39 sites) and the Open
Barrier fixture offset inputs (28 sites), preserving the original
integer types and values. Do not substitute named fixture constants
for independent expected results, alter test flow, or remove assertions.
Evidence directory:
`out/verification/native-clang-tidy/batch-c-20261205-qj8tokh1/`.

The scoped `clang-tidy-21 --fix` invocation targeted only
performance-unnecessary-value-param and the Disruptor test TU. Exported
YAML contained eight complete two-insertion groups (16 operations) with
no header destinations. The applied test file hash exactly matched the
reviewed preview. Four callbacks now borrow the token only during their
invocation; four transfer the callback-local token on its sole, last
use to an existing by-value callee. A deterministic C++20 jthread probe
verified cancellation and condition wakeup for the original copy and
the const-reference, copy-forward and move-forward alternatives (4/4).

The remaining 67 substitutions are type-preserving `constexpr int`
test inputs only, selected at the exact pre-edit diagnostic positions.
Removing the three declarations and reversing the named constants
reproduced both original source files byte-for-byte. The only changed
owned files are three test TUs; production sources, public headers,
analyzer policy and compilation database are unchanged. All 84 test
declaration and 721 ASSERT/EXPECT starting lines in the changed files
are identical; diff review also verifies no modified assertion expression
or independent expected value. The final Native Debug and ASan/UBSan
builds each passed 233/233 non-broker tests with zero failures/skips.
The two real-broker tests are deliberately outside the verification scope.

### Batch C final acceptance

LLVM 21.1.8 completed the exact 33/33 handwritten TU set with the same
effective full configuration and original compilation database SHA-256.
The source and original database hashes were stable throughout the run.

| Metric | Batch B final / Batch C baseline | Batch C final |
| --- | ---: | ---: |
| Warning emissions | 1,137 | 1,062 |
| Distinct path/line/column/check sites | 695 | 620 |
| Unnecessary value parameter | 16 | 8 |
| Magic numbers | 388 | 321 |
| Introduced diagnostic sites | 0 | 0 |
| Analyzer errors | 0 | 0 |

Exactly 75 distinct sites were removed (8 automatic and 67 manual);
all other check counts are unchanged. The strict unchanged-line
comparison initially flags seven existing literal diagnostics whose
columns move on edited lines. Byte-level mapping of the SHA-verified
baseline and final source proves these are the same two literal 4
locations in stop-token calls and five literal 11 locations in retained
record setup. The final mapped comparison has 75 removals and zero
unmapped additions (see `byte-mapped-comparison.json`); those seven
locations are not new warnings.

**Specification review:** unchanged production source and header hashes
establish that this batch does not change public signatures, layout,
Matching/Kafka/Replay/Lease contracts, allocation or sequencing
operations. Test fixture input values and independent assertions remain
unchanged; no coverage was retired. The stop-token changes stay inside
the jthread invocation and retain the shared stop state; move occurs
only at the last use. Both non-broker native suites passed; real broker,
throughput, full Local and hosted certification are not claimed.

**Standards/security review:** no new suppressions, analyzer changes,
external dependencies, unsafe paths, permissions or credential handling.
Do not turn other meaningful test literals or unchecked Optional sites
into artificial constants or throwing accessors solely to reduce a
number. The 620 remaining sites still require per-site triage in #210.

**Retrospective:** restrict the FixIt file/check scope, keep independently
verifiable fixtures and record the byte-level preview. Unchanged warnings
on modified lines may shift columns; review their exact tokens rather
than misclassifying them as new warnings. Tests and diagnostic ledgers
belong to the accepted final source identity, not an earlier build.

## Batch D — 100 additional distinct diagnostic sites

Checkpoint: previous batch committed as `b35036da`; start from 620
unique (path, line, column, check) diagnostic sites across 33 native
translation units. Preserve the previous configuration and original
compilation database. Acceptance: exactly 100 reviewed removals, no
unmapped additions, unchanged independent test oracles, no public
signature/layout change, full non-broker native and sanitizer suites.

| Rule | Scope | Reviewed removals |
| --- | --- | ---: |
| performance-unnecessary-value-param | Two final-use stop-token copies in Disruptor blocking waits | 2 |
| readability-magic-numbers | Driver fixture order offsets and command indices | 48 |
| readability-magic-numbers | Driver fixture input capacities | 11 |
| readability-magic-numbers | Driver and runtime fixture wait/lease/shutdown budgets | 37 |
| readability-magic-numbers | Dependent processor batch size | 2 |
| Total | Four native source/header files | 100 |

**FixIt review:** run clang-tidy 21 first with only the targeted check,
header path and two lines. The export contains exactly four zero-width
insertions (two `std::move(stop)` expressions). Apply via `--fix` only
after inspecting the replacements; the resulting bytes match the
preview. The stop tokens are passed by value, used for the last time at
each forwarding boundary, and the original barrier token captured by
its predicate is unaffected. Other available signature-changing FixIts
are intentionally deferred. The timed wait, waiter counter, memory
orders, channel capacity and stop-state semantics are unchanged.

**Manual review:** replace only selected test input integer tokens
with purpose-specific local/anonymous-namespace `constexpr int` names.
The original literal types and values, duration units, fixture command
identities, expected offsets and assertions are preserved. The exact
reverse transformation recovers each original source byte. No
checker suppressions, configuration changes or unrelated reformatting.

Evidence directory: `out/verification/native-clang-tidy/batch-d-20261205-ts2c7jq1/`.
The reviewed FixIt YAML, direct-fix log, manual token ledger, CDB
checksum and before/after source hashes are retained there. The native
CMake build and 233 non-broker CTest cases passed; an independent
ASan/UBSan Debug build and the same 233 tests passed (zero skipped).
The focused C++20 probe exercised 100 active stop requests through
both forwarding layers and verified the original stop token still
shares the source state. Real Kafka broker, full Local/hosted deployment,
throughput and TSAN certification are not claimed.

### Batch D final verification and review

- Full native clang-tidy log: exact coverage of all 33 tracked C++
  translation units; 962 in-scope warning emissions, 520 distinct
  diagnostic sites (from 620), zero compiler errors.
- Distinct site counts: magic numbers 321 to 223; unnecessary
  value parameters 8 to 6; all other rule counts unchanged.
- Full message signatures: 626 to 526. All 100 selected sites
  removed; all retained signatures match at byte-mapped locations
  (145 shifted signatures, zero unmatched or newly added signatures).
- All 54 source/config hashes match the scan input ledger; original
  compilation database checksum remains unchanged
  (ba8041ef38d6ed29ffdcbbb0965973c09076580d6edd03de66f2236792743e5b).
- Evidence: after.log, after-sites.json, after-summary.json and
  byte-mapped-comparison.json in the Batch D evidence directory.
  The original postprocessor incorrectly assumed one message per
  site. Six sites have multiple TU-dependent messages. The corrected
  independent postprocessor completed successfully. The original
  session could not be retrieved after chat handoff, so the raw
  scanner process exit status is not verified (null in the summary);
  completion is evidenced by the full log and exact comparison.

**Spec review:** production change is limited to two last-use
by-value stop-token moves. Public signatures, layout, cancellation
state, wait duration, memory ordering and SPSC contracts are unchanged
by inspection. Kafka ACK-before-commit, deterministic replay and lease
fencing code were not changed. Independent assertions, fixture values,
types, and time budgets remain intact. Native and ASan/UBSan suites
each passed 233/233; the active cancellation probe passed 100/100.

**Standards/security review:** purpose-specific C++20 constants and
last-use moves; no blanket suppression, checker/config or dependency
change, permission or credential handling change, or external service
operation. Real broker, TSAN, full Local/hosted and production
throughput remain outside the verified scope.

**Retrospective:** count unique (path, line, column, check) keys while
retaining every distinct full message signature for regression checks.
Capture the raw scanner exit status before postprocessing in future
runs. Preview FixIts and reject unreviewed signature changes; retain
independent test oracles rather than sharing expected values with
fixture inputs merely to remove diagnostics. Batch D remains
uncommitted; no push.

## Batch E — 100 additional distinct diagnostic sites

Squash the four local native modernization commits into `be398ad7`
without changing the Git tree or unrelated work in progress. The
Batch D 520-site ledger and 54 source/config fingerprints remain the
baseline. Target 420 sites, with no added diagnostic signatures.

| Scope | Selected magic-number sites |
| --- | ---: |
| Disruptor sequencing fixture capacities and input generation | 26 |
| Event encoder hex helpers and replay fixture inputs | 21 |
| Kafka fixture publisher hex and CLI argument contracts | 20 |
| Input offset ledger fixture capacities | 6 |
| Messaging adapter fixture clocks, lease and retry inputs | 13 |
| Partition replay fixture capacity and retained record inputs | 14 |
| Total | 100 |

Previewed clang-tidy 21 FixIts for the remaining unnecessary value
parameters, static/const member suggestions and missing forwarding.
The ten proposed signature-changing diagnostics were deferred to
preserve interfaces and lifetime semantics; the repeated visitor
invocation has no exported FixIt and is not changed into repeated
rvalue forwarding. No automatic fixes were applied in this batch.
The selected integer replacements are named C++20 constants with
identical value and type. Independent assertions remain literal;
the exact reverse transformation restores all six original files.
No production source, configuration or check policy was modified.

Evidence: `out/verification/native-clang-tidy/batch-e-20261205-dx72292h/`.
The native build and 233 non-broker tests passed without skips.
Four offline fixture CLI cases (invalid argument counts, odd-length
and invalid hexadecimal input) preserved their expected exit codes.
Full clang-tidy and sanitizer verification completed successfully.

### Batch E final verification and review

The full scan returned exit 0, covered precisely 33/33 translation
units, emitted 862 in-scope warnings and reduced distinct sites from
520 to 420 (magic numbers 223 to 123). The full signature count is
526 to 426. All 100 selected keys were removed, 116 retained signatures
shifted locations, and there are zero missing or newly added mapped
signatures and zero compiler errors. All 54 source/config fingerprints
and the original compilation database checksum match the evidence.

The independent ASan/UBSan Debug build passed all 233 non-broker
cases with zero failures or skips. Native build and test results are
also complete. The raw scanner status is recorded before diagnostic
postprocessing in scan-exit.txt; after-sites.json, after-summary.json
and byte-mapped-comparison.json retain the exact diagnostic evidence.

**Spec review:** byte-reversible literal replacement only; source
production hashes, public interfaces, ownership, replay, SPSC and
ACK-before-commit contracts remain unchanged. Fixture inputs preserve
values, integer types, duration units, CLI argument positions and
independent assertions. No test timeout or coverage was weakened.

**Standards/security review:** C++20 named constants retain literal
types; no new suppression, dependencies, permission or credential
changes. Hex validation and CLI failure modes remain unchanged.
Real Kafka broker, TSAN, full Local/hosted and throughput verification
are not claimed. No canonical infrastructure was touched.

**Retrospective:** prefer exact FixIt previews to signature-changing
automation; preserve site and full-message keys separately. Capture
raw status before postprocessing and verify exact TU coverage. Keep
this batch uncommitted pending the next explicit commit request.

## Batch F — 150 additional distinct diagnostic sites

Batch E was committed as `6c4dbf60`. Baseline: 420 sites across 33
native translation units. Target: 270 distinct sites, no additions.
Selected 100 magic-number sites and 50 Optional-access sites in tests,
fixtures and the benchmark; no production source or config changes.

FixIt preview for the selected checks exported no replacements.
Previously reviewed signature-changing FixIts remain deferred.
The literal tokens retain their exact values and deduced types.
Keep expected thresholds independent of production constants.

Initial explicit fatal guards removed Optional-access diagnostics but
introduced cognitive complexity diagnostics; reject that version.
The replacement uses a checked lvalue accessor in existing test
support, retaining all original presence assertions. The helper checks
engagement before dereference, returns the same mutable or const
reference and rejects empty input with bad_optional_access. No
production exception behavior changes. A standalone C++20 probe
verified reference identity, move-only ownership and empty failure.
The exact reverse transformation recovers original source bytes.

Evidence: `out/verification/native-clang-tidy/batch-f-20261205-g8c12b5p/`. The rejected first attempt
is retained under attempt-1. The final source ledger, raw scan status,
build logs and test XML use the replacement version.

Sanitizers: CMake defaults OFF; ci-sanitize inherits Debug ci-fast and
enables private compile/link -fsanitize=address,undefined with
-fno-omit-frame-pointer. No project sanitizer suppression, ignorelist
or no_sanitize attribute was found; ASAN_OPTIONS, UBSAN_OPTIONS and
LSAN_OPTIONS were initially unset. No CI or configuration change.
For this run explicitly set ASAN_OPTIONS=halt_on_error=1:detect_leaks=1
and UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1. Verify all 33
native compile records contain instrumentation and inspect the CTest
log and XML for errors, including recoverable undefined behavior.

The replacement version passed native and ASan/UBSan 233/233 tests
each, zero failures or skips and no sanitizer diagnostic signatures.
Additionally build the two EXCLUDE_FROM_ALL capacity/memory targets
and run 6 bounded capacity and 5 bounded memory tests (native only).
Their source bytes were unchanged between attempts. Full resource-
intensive profiles, real broker cases, TSAN and deployment are outside
the verified scope. Full clang-tidy comparison completed successfully.

### Batch F final verification and review

Raw scanner exit 0; exact coverage of 33/33 translation units.
420 to 270 unique diagnostic sites (magic numbers 123 to 23;
unchecked Optional access 155 to 105), 721 warning emissions,
426 to 276 distinct full message signatures. All 150 targets removed;
158 retained signatures shifted, zero unmapped, missing or added
signatures and zero compiler errors. All 54 source/config hashes and
the original CDB checksum are unchanged from the recorded scan inputs.

**Spec review:** only test/helper/benchmark source changed. Preserve
all value/type semantics, independent test expectations, original
presence assertions, CLI and benchmark contracts, mutable/const
reference identity and move-only ownership. Production API, ABI,
matching, replay, SPSC, Kafka acknowledgement and fencing unchanged.

**Standards/security review:** no new suppression, unsafe access,
credentials, permissions, dependency or external infrastructure
changes. The checked accessor has a defined failure for empty values;
existing fatal assertions remain the primary test failure boundary.
The strict sanitizer run produced no error signatures.

**Retrospective:** inspect cognitive complexity when making checks
explicit in GTest bodies. Preserve the fatal oracle rather than
adding redundant branches. Prefer checked lvalue access with a
small test-only helper; capture raw scanner exit and compare all
message variants. Verify opt-in targets separately and do not
claim full-envelope or broker coverage. Batch F remains uncommitted.

## Batch G — 150 additional distinct diagnostic sites

Batch F committed as `2269848c`. Baseline: 270 distinct sites.
Target 120, with zero new sites across all 33 translation units.
The selected original sites are 105 unchecked Optional accesses,
23 magic numbers, 19 special-member-function diagnostics, two nested
conditional operators and one namespace using-directive.

Prioritize FixIt preview; the selected sample exports no replacements
and previously reviewed signature-changing fixes are deferred. Test
accesses use explicit engagement checks without removing existing
fatal presence assertions. Lvalues preserve mutable/const reference
identity; rvalues materialize the contained value so no reference to
a destroyed temporary escapes. The test-only failure remains
bad_optional_access and production exception behavior is not changed.

Name private/detail protocol sizes, default wait-policy values and
independent test oracle constants without changing the values, units
or array extents. Explicitly state copy/move deletion for existing
noncopyable, nonmovable owners; prevent duplication of the internal
curl lifecycle and exit signal. Stateless abstract interfaces retain
default construction/copy/move behavior; ExternalAdmission retains
its movable unique_lock. The public runtime driver was already
noncopyable/nonmovable due to owned unique_ptrs and destructor.
An independent before/after header probe verifies identical size,
alignment, aggregate status and available copy/move traits for 18
types. This is not a full ABI certification.

The Kafka error mapping preserves queue-full, fatal, unavailable and
successful outcomes and clears occupied with the same memory order.
The seeded fixture preserves RNG calls and time-in-force mapping;
the benchmark uses explicit declarations rather than a using-directive.

Evidence: `out/verification/native-clang-tidy/batch-g-20261205-qo37cjpu/`.
The first complete scan reports 132 sites: all 150 original targets
removed but 12 added (one helper rvalue-reference finding and eleven
previously unreported Optional accesses in a replay test). The
existing cognitive complexity score in that test decreases from
113 to 112. Reject that first version and preserve it under attempt-1.
Correct the rvalue accessor with rvalue-qualified optional dereference
and check the eleven newly revealed accesses, retaining assertions.
A C++20 probe verifies actual helper reference identity, value
materialization, move-only ownership and both empty failure paths.
The target count is based on the original baseline, not newly
revealed diagnostics.

Final validation runs against the final source ledger, including
native CTest, strict ASan/UBSan, bounded capacity/memory tests and
full clang-tidy. No configuration or suppression changes are used.

### Batch G final verification and review

Raw scanner exit 0, exact coverage of 33/33 translation units.
270 to 120 unique diagnostic sites, 150 original sites removed and
zero added sites. 215 warning emissions; 276 to 120 distinct full
message signatures. All 53 shifted retained signatures map by
unchanged source line bytes and column; the one retained complexity
message improves 113 to 112. Zero unmapped/missing signatures and
zero compiler errors. All 54 source/config fingerprints and original
compilation database checksum match the recorded scan inputs.

Final native build and CTest: 233/233 passed, no failures/skips.
Final independent ASan/UBSan Debug build and CTest: 233/233 passed,
no failures/skips or sanitizer error signatures; all 33 native
compile entries instrumented. ASAN_OPTIONS=halt_on_error=1:detect_leaks=1
and UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1; LSAN_OPTIONS
unset. Native bounded capacity/memory: 6/6 and 5/5 passed.
An initial bounded-build command used the CTest benchmark name rather
than the CMake target; corrected and reran both opt-in targets.
No sanitizer suppression or clang-tidy configuration changes.

**Spec review:** no changed existing valid production calls, field
types/extents/default values, memory orders, publication status,
wire schema, ACK-before-commit, replay or fencing. SPSC ownership
unchanged; explicit nonmovability of owners and defaulted empty
interfaces preserve measured type characteristics. The header probe
is evidence for 18 type layouts/traits, not full ABI certification.
All original assertion thresholds and test timeouts are preserved.
The rvalue helper materializes a value; lvalues retain reference
identity. Empty inputs fail explicitly rather than dereference.

**Standards/security review:** C++20 explicit ownership and constexpr
values, no new dependencies, unsafe filesystem actions, credentials,
permissions, external services or suppressions. TLS and Lease
failure behavior unchanged. Real Kafka broker, TSAN, intensive full
capacity/memory profiles, full Local/hosted and production throughput
are not verified.

**Retrospective:** changing control flow may make existing unchecked
Optional accesses visible to the analyzer. Recheck all diagnostics
and fix new findings instead of counting them as original removals.
For a temporary Optional, use its rvalue-qualified dereference to
materialize a value safely. Keep diagnostic sites separate from
message signatures and retain the rejected attempt evidence.
Batch G remains uncommitted pending explicit authorization.


## Batch H — remaining diagnostic review (target 120)

Squashed the four local modernization commits into 3243bbfa,
with an identical Git tree and unrelated working changes preserved.
Baseline: 120 distinct sites. This batch removes six, not 120.

- Applied one previewed, line-limited clang-tidy FixIt to the private
  exception reporting method; owned exception copies remain intact.
- Use a value parameter for the internal retained traversal visitor.
- Extract CPU and timestamp parsing helpers, simplify exact pinned
  Lease duration validation, and deduplicate interruption classification.
- No test assertions, public signatures, configuration or suppressions
  changed.

Evidence: out/verification/native-clang-tidy/batch-h-20261205-1wiv748g/.
Full clang-tidy: 33/33 exact tracked translation units, raw exit 0,
120 to 114 unique sites, 215 to 194 warning emissions. Exact mapped
message comparison: zero new or missing retained diagnostics.
Rule deltas: cognitive complexity -4, unnecessary value parameter -1,
missing std forward -1. All 54 source/config hashes and the original
compilation database checksum match the scan inputs.

Native build and CTest: 233/233 passed. Separate strict ASan/UBSan
build and CTest: 233/233 passed; halt on error, leak detection enabled,
UBSan stack traces enabled, LSAN_OPTIONS unset. No sanitizer errors
detected in test output. Bounded capacity and memory tests: 6/6 and
5/5 passed. Real Kafka broker, TSAN, full capacity/memory profiles,
deployment and production throughput are not verified.

Spec/standards/security review: preserve stop/exception ownership,
integer type dispatch, timestamp rounding, failure classification,
ACK-before-commit, replay, Lease fencing and SPSC ordering. No new
dependencies, credentials, permissions or external service changes.

Remaining 114 sites require further individual review. Test complexity
is frequently driven by GTest macros; extracting fatal assertions can
change failure control flow. Allocation counting hooks, POSIX and
Kafka FFI, runtime-sized atomic arrays and public API diagnostics
need explicit contract review; do not introduce recursive allocation,
unsafe lifetimes or ABI changes to meet a numerical target. Additional
safe refactors remain possible, but zero diagnostics would require
decisions on justified boundary exceptions or architectural changes.
No new blanket suppressions. Batch H remains uncommitted.

## Batch I — Startup and FFI failure contracts

### Current implementation and contracts

- The CLI owns startup configuration and process signal installation.
  Both signal registrations are checked before adapter construction.
  SIGTERM registration failure triggers SIGINT restoration; restoration
  failure is reported explicitly. The handler only sets a compile-time
  proven lock-free atomic flag.
- Environment values are owned before adapter construction, including
  environment label, requested CPU set, and Kubernetes connection settings.
  Empty and missing Kubernetes host values remain distinct; validation
  is mode-specific. CPU parsing/affinity and independent health probe
  behavior are preserved.
- Terminal exits 2/3/4 preserve the primary failure when secondary
  metrics or status reporting fails. Both reporters are attempted
  independently.
- The coordinator rejects failed SHA256 fingerprints before deduplication
  and input admission. The encoder rejects failed event or trade ID
  digests; encoding failure enters `MATCHING_EVENT_ENCODING_FAILED`.
  Neither failure advances the committed boundary or offers publication
  after failure. Successful identity and wire bytes are unchanged.
- The curl list head is adopted only when the owner is empty; append
  failure preserves the existing owner. Kafka copy-before-return and
  success-only headers ownership transfer remain required.
- Public signatures, wire format, admission/verification gates,
  hot-path allocation/copy budgets, dual SPSC rings, ACK-before-commit,
  deterministic replay, Lease fencing and fail-closed contracts remain
  intact. No production injection API or generic FFI abstraction is
  introduced; TLS and permission configuration remain unchanged.

### Permanent regression coverage

- `MatchingStartupTest.FailedFirstRegistrationDoesNotInstallSecondHandler`
  verifies rejection after only the SIGINT registration attempt.
- `MatchingStartupTest.FailedSecondSignalRegistrationRestoresFirstHandler`
  verifies rejection, ordered signal/handler registration attempts, and
  actual restoration of the simulated previous SIGINT handler.
- `PartitionReplayCoordinatorTest.DigestFailureRejectsInputBeforeAdmission`
  verifies fail-closed rejection, an empty input SPSC, and no publication
  or committed-boundary advance.
- `PartitionReplayCoordinatorTest.DigestFailureCannotPublishOrCommitExecutedInput`
  verifies fail-closed rejection after writer execution, no publication
  offer or commit, and an unchanged committed recovery baseline. Both
  coordinator tests use the same test-only RAII helper that temporarily
  selects an unavailable provider in a thread-default OpenSSL context.
- `simplematch_matching_startup` uses independent run-owned output paths,
  a bounded checksum FIFO handshake after both STARTING writes, and two
  real artifact-rejection cases with one reporter obstructed at a time.
  It verifies primary error/exit 2, the secondary reporter failure and
  the surviving reporter's fresh FAILED state, static fencing, and
  isolated readiness. The 20-second CTest timeout remains. Normal failure
  cleanup is bounded; SIGKILL does not guarantee EXIT trap execution.

Golden encoder fixtures and deterministic replay tests also cover
successful identities and wire bytes.

Coverage boundaries: no dedicated permanent regression test exercises
the combined SIGTERM registration and SIGINT restoration failure
diagnostic, selective second (trade ID) digest failure, or curl
ownership fault injection. The startup CLI smoke exercises exit 2,
not exits 3/4. These are not direct permanent regression coverage.

## Batch J — Private domain roles and required state

- Taker average-price calculation accepts the existing `ShareQuantity`
  and `FixedPrice` types and returns a `FixedPrice`. The calculation,
  rounding, integer bounds and allocation-free matching path are unchanged.
- The private publication offer requires an owned record snapshot and its
  publication ID. A pending publication requires its encoded record and
  ID and starts in `kPending`. Braced initialization preserves the record
  copy before ID advancement; copy/move retains the actual publication
  state. ACK-before-commit, replay and fencing are unchanged.
- The Kafka fixture publisher uses named command, order and account IDs
  at the call sites; the serialized fields, fixture sequence and
  publication gates are unchanged.
- Public API and public aggregate layout are preserved. Public command/context
  default construction, retained-offset bounds and artifact/command
  factory parameter warnings require their own contract review; no
  default sentinel or public signature is introduced to silence them.
- Existing regression tests cover average-price rounding and large
  products, allocation budgets, publication ACK and commit ordering,
  deterministic replay and ownership fencing. No new permanent tests,
  migration fixtures or production test hooks are needed.

## Batch K — Remaining non-complexity diagnostic contracts

- The private driver result mapping is static; the supervisor wait
  strategy is const. Result classification, backoff, stop and fencing
  behavior are unchanged; no public signatures or layouts change.
- Benchmark argument parsing returns no options when help is requested;
  main returns normally before allocating the workload. Usage bytes,
  exit code, preceding argument errors and trailing-argument precedence
  are preserved. Existing regression gates remain; no migration tests.

## Residual risk disposition (#210)

The disposition applies to the 46 complete diagnostic tuples in the
policy scan of `618c9582` plus the approved test child configuration.
Locations below refer to that source baseline, not another task's
uncommitted topology changes. A retained advisory is not a declaration
that every conceivable caller or dependency behavior is safe.

### Public construction and API boundaries (13 sites)

The initialization and positional-argument diagnostics describe real
misuse hazards rather than proven bugs in the owned execution paths.
The following individual decisions rely on construction, call paths and
failure checks, not on the absence of a sanitizer report.

| Site (under `matching-engine/`) | Disposition and evidence |
| --- | --- |
| `include/simplematch/matching/core/deterministic_matching_core.hpp:120` (context) | Retain with contract follow-up: `create` validates bounded text and nonnegative partition and initializes all four fields; decoder supplies named protocol fields. Plain default initialization may leave `partition_id` indeterminate; no owned read of such a context was found. |
| Same header `:162` (command) | Retain with contract follow-up: the four factories explicitly initialize context, tag and payload. Decoder failure constructs a value-initialized context and a tagged close placeholder; coordinator checks `accepted()` before use. Runtime slots are disengaged optionals until publication of an initialized command. Do not introduce a default executable tag to silence lint. |
| `include/simplematch/matching/runtime/partition_replay_coordinator.hpp:61` (offsets) | Retain with contract follow-up: adapter starts low/high at -1, checks query errors and returns all fields; test fake supplies explicit bounds. Recovery checks negative/reversed bounds and committed offset before planning, or returns no replay for absent/nonpositive commit. Plain default construction is not an initialized Kafka watermark. |
| Same header `:88` (retained batch) | Retain: caller passes first, exclusive end and record capacity in named order from bounded traversal; adapter rejects negative/reversed ranges, zero capacity and out-of-retention ranges. Traversal rejects oversized and noncontiguous results. Public virtual signature remains unchanged. |
| `src/deterministic_matching_core.cpp:268` (identity factory) | Retain with contract follow-up: decoder passes artifact, session, routing and partition by named field expressions; coordinator compares them to the pinned identity before admission. Same-type operands can be swapped by a future caller; factory alone does not prove their semantics. |
| `src/market_reference_artifact.cpp:225` (artifact load) | Retain: CLI supplies separately read artifact bytes, checksum, trading day and profile. Lowercase SHA-256 format, raw-byte digest and expected metadata/routing validation reject swapped or invalid inputs. Existing checksum/route rejection tests cover that boundary. |
| `src/deterministic_matching_core.cpp:365` (instrument vector) | Retain ABI: legacy value-taking overload delegates to the const-reference implementation; constructor validates and owns separate book entries, retaining no borrowed input. A signature change is not an allocation-free hot-path fix. |
| `include/simplematch/matching/disruptor/disruptor.hpp:595` (stop token) | Retain: run owns a cancellation-token value throughout its wait loop, and waits forward a token to the barrier; callers move local jthread tokens. No change to stop-state lifetime or wait semantics. |
| `src/matching_runtime_supervisor.cpp:120` (CPU set) | Retain ABI: input is parsed synchronously into owned CPU IDs; range/ID bounds checked, no retained string view. |
| `src/rdkafka_runtime_adapter.cpp:164` (brokers) | Retain ABI: validates nonempty brokers and passes the value to vendor configuration before constructing the owned consumer. |
| Same source `:165` (group) | Retain ABI: validates nonempty group; passed under the distinct `group.id` key, with auto-commit/store disabled. No borrowed constructor parameter survives. |
| `src/market_reference_artifact.cpp:217` (static candidate) | Retain existing const-member overload and ABI; delegates to profile-aware validation, which is already static. |
| `src/matching_event_encoder.cpp:253` (static candidate) | Retain existing encoder interface and ABI; pure deterministic encoding validates context/offset and returns an owned record. Existing pinned wire and replay tests verify it. |

The Native API owner should revisit the three aggregate construction
hazards and same-type identity/range arguments when an API redesign or
new non-factory caller is proposed. Their latent misuse can have high
impact, but no reachable uninitialized read or swapped production call
was established in the owned baseline. Require an explicit construction
contract and ABI review before making them non-aggregates, introducing
sentinels or changing signatures. This is a bounded P2 design follow-up,
not permission to read indeterminate data or a claim about external
callers.

### Concurrency, lifetime and boundary operations (25 sites)

| Sites | Disposition and evidence |
| --- | --- |
| `disruptor.hpp:217,279` (2) | Retain runtime-sized atomic availability storage. `make_unique<T[]>` owns a checked, power-of-two fixed extent; all slots initialized before publication; masked indexes stay within extent, release stores and acquire observations preserve publication. Generic multiproducer tests exercise concurrent claims; production dual SPSC is unchanged. |
| `matching_main.cpp:61` (1) | Retain the process-lifetime signal flag: compile-time always-lock-free check, handler performs only relaxed atomic store, consumers observe only cancellation, not publication of other state. Startup registration/failure tests and SIGTERM loopback parity support the lifecycle contract. |
| `matching_core_allocation_test.cpp:26,27` (2) | Retain test-only atomic allocation flag/counter; scoped enable/reset/disable and atomic increment avoid recursive allocation. Dedicated executable, non-overlapping counting scopes; not a general profiling or concurrent-session API. |
| `matching_main.cpp:101` (1) | Retain environment getter: immediately copies the NUL-terminated result, distinguishes absence from empty; configuration, pod/Lease and standalone probe reads precede owned Kafka/runtime worker startup. No native environment mutator was found. Requires immutable process environment during reads; concurrent third-party mutation is not proven safe. |
| `matching_capacity_envelope_test.cpp:584`; `matching_memory_envelope_test.cpp:917,968,1049` (4) | Retain test admission reads; exact opt-ins precede their workload, and no owned code mutates the process environment. Preserve explicit disabled-test/resource gates; no high-resource verification is implied. |
| `matching_messaging_adapter_test.cpp:573,574,631,632,636` (5) | Retain isolated broker/topic and required-fixture admission reads; absence/empty checks precede construction, and mandatory fixture absence fails rather than silently passing. No owned environment writes; require externally stable environment. |
| `matching_runtime_supervisor.cpp:54` (1) | Retain bounded CPU integer parsing: nonempty input, exact exclusive end, complete consumption, range check and no C-string assumption. Existing out-of-range CPU regression remains. |
| `matching_capacity_benchmark.cpp:183` (1) | Retain bounded positive-size parsing: empty rejection, full consumption and no zero; prior benchmark CLI parity and invalid-argument regression. |
| `matching_kafka_fixture_publisher.cpp:188` (1) | Retain bounded partition parsing: nonempty, full consumption and range checked against explicit fixture partition count. |
| `matching_capacity_benchmark.cpp:271`; `matching_capacity_envelope_test.cpp:698`; `matching_memory_envelope_test.cpp:154` (3) | Retain POSIX `rusage` union access: Linux-only, initialized storage, successful `getrusage` before reading platform-owned `ru_maxrss`; preserve KiB/byte conversion and missing-sample behavior. Not portable C++ union type punning. |
| `partition_replay_coordinator.cpp:111` (1) | Retain byte-view cast to `const unsigned char*` for SHA256, exact input length, owned digest buffer, null result fails before admission; digest-failure regressions verify no publication or commit. |
| `rdkafka_runtime_adapter.cpp:609` (1) | Retain const cast only at COPY FFI seam. The pinned 2.14.2 header specifies copy before return, explicit byte lengths and no subsequent payload-pointer use; key copied and context retained until completion. Enqueue failure releases context, not ACK. No extra payload allocation. |
| `matching_kafka_fixture_publisher.cpp:408` (1) | Retain deliberate discarded `unique_ptr::release`: pinned C++ header specifies deletion/ownership on successful produce only, untouched on failure. Error throws while owner is intact; success relinquishes it exactly once. |
| `matching_messaging_adapter_test.cpp:724` (1) | Retain bounded best-effort abort in noexcept test deleter when the flag indicates a transaction may be pending, including failed begin; returned abort errors are not asserted. The successful path clears the flag after commit; commit assertions and independent offset checks remain mandatory. The isolated fixture owner should verify abort-failure cleanup before reusing a failed fixture; actual broker abort cleanup not tested here. |

### Intentional allocation hooks (8 sites)

`matching_core_allocation_test.cpp:36,66,144,148,152,156,188,193`
are intentional malloc/free calls implementing replacement global new
and matching delete overloads. Ordinary and aligned allocations use
their matching deallocation paths; allocation failure throws or returns
null according to the overload, and the counter detects ordinary and
aligned new. Replacing the hooks with allocating containers would recurse
or change what the independent allocation oracle measures. This test
counts C++ new, not all direct malloc/custom allocator activity.

No source remedy is warranted solely by these retained diagnostics.
The explicit P2 follow-ups are Native API construction hardening before
expanding callers, preserving a stable process environment at startup
and test admission, and isolated fixture abort-failure cleanup before
claiming real-broker failure recovery. The runtime/fixture owners must
reassess environment immutability on dependency or threading changes;
the broker fixture owner must validate cleanup and resource retirement
under abort failure and timeout before claiming that coverage.
ADR-0014 separately requires tracking before publication; existing
admission ordering has not implemented that accepted design. That
obligation and the extreme direct Standard-profile capacity/event-index
observation below remain separate design work, not waived by #210.
These are not new verified defect fixes or deployment acceptance.
Existing source-backed regression evidence is scoped to this baseline.

## Matching Core — New-order execution

- The private new-order path separates read-only liquidity admission,
  price-time matching and remainder disposition. FOK and a full ROD side
  share the same crossing rule and reject insufficient liquidity before
  mutating either side. A fully executable crossing ROD does not require a
  free resting slot. The execution progress value carries the remaining
  quantity and next output index to the remainder operation.
- Maker prices, arrival ordering, cumulative quantities, exact average
  prices, event defaults and ordering, and the deterministic state
  checksum are unchanged. Cancellation and barrier behavior are unchanged.
  No public interface, stored fields, allocation, locks or virtual calls
  are introduced. Existing strong symbols are preserved, and the core,
  command and event size/alignment measurements are unchanged.
- Existing core, allocation, golden encoder, replay and capacity tests
  remain the regression suite. A temporary before/after FOK probe
  verifies successful multi-maker execution and atomic insufficient
  liquidity on both sides; no permanent migration fixture or test hook
  is added.
- The vector front-erasure cost for a full maker sweep and the
  relationship between extreme direct Standard-profile capacity and
  signed event indices are pre-existing review observations, not changes
  in this refactor. They require separate scoped evaluation.

## Replay Coordinator — Admission and execution completion

- Common record, identity and fingerprint validation precedes dispatch
  to private duplicate and distinct admission paths. Duplicate inputs
  reserve and track a sequence without publishing to the Input Ring;
  distinct inputs retain the original capacity preflight, submit,
  ledger append, fingerprint, offset and tracking order.
- The output drain validates each event before advancing its count,
  queues only unsuppressed events, and completes the active command
  only after a matching end-of-input marker. The seal, Open/Close
  Barrier transitions, active-state reset and zero-output completion
  retain their order. ACK-before-commit, ownership checks, replay
  suppression and all result/failure categories are unchanged.
- The private fingerprint alias preserves the existing storage type.
  No public interface, stored fields, new allocations, locks or virtual
  calls are introduced. All existing strong symbols and the measured
  size/alignment of the coordinator, replay status and assigned record
  are preserved.
- Existing coordinator and driver regressions cover identity conflict,
  digest failures, backpressure, deduplication capacity, ordered
  outputs, out-of-order ACK, retained replay and fencing. No permanent
  migration fixture or production test hook is added. The internal
  corruption and tracking failure branches are checked by source
  equivalence, not by dedicated fault injection for every reason.
- The admission paths intentionally retain their separate sequence and
  ledger/offset operations because their ordering differs. The shared
  fingerprint extent is unchanged. ADR-0014's separate tracking-before-
  publication design remains unimplemented; this refactor does not
  authorize or implement that behavioral change.

## Runtime Lifecycle — ownership, operation and writer control

- The CLI creates the partition permit and its optional Lease adapter
  together. The adapter is destroyed before its borrowed permit; the
  same adapter observes acquisition retries and subsequent renewals.
  Static-mode fencing, missing/empty Kubernetes host handling, signal
  cancellation, NOT_READY reporting and exit classification are unchanged.
- The live partition loop owns driver start, readiness transitions,
  metrics, shutdown and recovery baseline persistence. Both live and
  successful shutdown paths save only a present, changed baseline and
  update their saved value only after persistence succeeds. Failed
  shutdown still obtains the baseline but does not save it. Primary and
  secondary failure reporting retain their original order.
- The Supervisor separates writer pinning and startup wait, the ordered
  deadline/ownership/stop checks, and idle/backpressure transitions.
  Strong and weak compare-exchange operations, acquire/release orders,
  terminal-state exclusion, notifications, drain and failure reasons are
  unchanged. No public interface, stored state, new locks, allocations,
  virtual dispatch, ring topology or external effects are introduced.
  All 36 existing Supervisor strong symbols and the measured layout of
  the Supervisor, external-effect permit and options are preserved.
- Existing startup, runtime, driver and fencing tests remain the
  regression suite; no new permanent test or fixture is needed for
  extraction. A temporary TLS loopback probe verifies SIGTERM during
  acquisition of a foreign-held Lease: the baseline Native, current
  Native and current ASan/UBSan binaries all return 0, report STOPPED
  with NOT_READY metrics, make no PATCH and create no baseline.
  The synthetic TLS fixtures and ABI probe are removed. This is not
  real Kubernetes or broker verification, nor direct coverage of CLI
  exit 3/4.

## Regression test structure and retirement

- Generic sequencing verifies terminal gating, dependent-stage ordering,
  and bounded concurrent zero/one/many frames. Actual MatchingRuntime
  tests verify command/event identity, rejection on a full input ring
  and admission before Core mutation. The illustrative two-ring and
  non-adopted one-ring Matching pipelines are retired; their independent
  terminal-gating and payload checks are covered by these existing
  interfaces. No production seam or permanent test case is added.
  The generic checked-optional helper is independent of Matching Core;
  its existing reference, value and failure semantics are preserved.
- Capacity workloads own their Core, serial, encoder and summaries.
  Independent expected identities, per-command assertions, checksums,
  phase digests and resource gates remain. The bounded memory profile
  uses one local context factory, preserving measurement lifetimes,
  high-water and address-space restoration checks.
- Driver pressure scenarios share setup without merging distinct fenced
  owner and fatal-ACK outcomes. Scheduled replay owns its RNG, records
  and delayed acknowledgements; commit ceilings, wire identity, ordering
  and final checksum remain independent. Full-day recovery uses the
  existing scoped baseline fixture. Seeded encoder replay maintains both
  Core and encoder lifetimes across all commands, preserving the seed,
  pauses and per-command byte comparison.
- Fatal assertions stop the enclosing workload. Concurrent wait tests
  coordinate both wait attempts while the observer is blocked, release
  before joining and retain a bounded negative observation; this does not
  prove an internal join-entry schedule. Resource opt-ins, real broker
  exclusion, memory orders and production behavior are unchanged.

## Current native verification status

- Verified against the native port policy in `vcpkg-configuration.json`:
  Protobuf 6.33.4#2, OpenSSL 3.5.10 LTS, curl 8.23.0, librdkafka 2.14.2,
  and the remaining pinned dependency closure in
  [Native dependencies](../../development/dependencies.md#native-port-version-policy).
- Native CTest: 236/236 passed, zero failures or skips.
- Strict ASan/UBSan CTest: 236/236 passed, zero failures or skips;
  all 33 first-party compile entries are instrumented.
- Bounded capacity: 6/6 passed in Native and ASan/UBSan; bounded memory:
  5/5 passed in Native. Memory limits are not combined with ASan's virtual
  address reservations. Five sequencing, waiter and driver cases also
  passed 30 consecutive runs each. Earlier Batch O evidence covers the
  bounded 150-book, 1,024-orders-per-side Native saturation case: two
  equivalent runs each rested 307,200 orders, rejected 300 excess orders
  and emitted no trades. This is a Core workload, not the full
  high-resource profile.
- Benchmark CLI parity evidence from the unchanged benchmark source:
  6/6 command-line scenarios preserve exit status, stdout and stderr,
  including help precedence and invalid arguments. The current full
  CTest suite reruns the benchmark and invalid-argument gates.
- Test lifecycle review: two illustrative GTest cases are retired, with
  their independent contracts covered by existing production-interface
  and generic sequencing tests. No new permanent case is added.
  The capacity benchmark retains deterministic workload verification and
  the invalid-argument CLI regression. The fixture publisher remains a
  dependency of Kubernetes Open Barrier verification; its existing CLI
  modes are unchanged. One-off CLI parity scripts are not maintained as
  regression fixtures.
- Pre-policy Batch O clang-tidy: 33/33 first-party TUs, raw exit 0, 86 unique complete
  diagnostic tuples, 147 emissions, zero new or missing mapped diagnostic
  identities, zero emission mismatches, and zero compiler errors.
  New-order execution, coordinator admission and output draining no longer
  exceed the cognitive complexity threshold; runtime startup, the live
  lifecycle and writer control also satisfy the configured threshold.
  The remaining sites include 40 cognitive complexity (all tests),
  8 intentional allocation-hook and 38 other diagnostics.
  Ten cognitive-complexity sites are removed and four are rescored,
  including two increases that preserve independent regression oracles.
  The compilation database and 59 source/config hashes are verified:
  51 baseline paths are unchanged, seven existing test paths differ and
  one test-only header is added. No production source differs from the
  runtime lifecycle baseline.
  No policy or suppression changes in that source-remediation batch.
- Current test-complexity policy: production keeps threshold 25 and all
  338 checks; tests retain 337 checks, excluding only the approved
  complexity metric. Scoped positive/negative, strict/advisory and
  malformed-source fixtures pass. The full source-aligned 33-TU scan
  exits 0 with zero compiler errors, 46 unique diagnostic tuples
  (20 production, 26 test), and 107 emissions. Exactly 40 test complexity
  sites are excluded; no other identity or emission differs. Of 59
  source/config hashes only the test policy differs from Batch O.
  This is not a source fix for the excluded sites. All 58 non-child
  fingerprints match `618c9582`, and the approved child policy matches
  the live file. Native/ASan/UBSan, capacity, memory and ABI evidence is
  source-aligned to that baseline; it was not re-executed for the policy
  and disposition changes.
- Separate live-worktree scan: the other task's 13 modified Native source
  and test files were not edited by #210. The same compilation database
  covers exactly 33/33 TUs with raw exit 0 and zero compiler errors.
  All 59 source/config fingerprints match before and after the scan.
  Exact byte-line mapping from `618c9582` finds the same 46 diagnostic
  tuples and 107 emissions, zero unmapped or missing prior sites, zero
  unexpected sites and zero emission differences. This confirms no
  diagnostic regression at that snapshot, not behavior or regression
  certification of the separate topology work.
- Independent Standards and Spec disposition reviews: no confirmed P0/P1
  among the 46 sites; P2 bounded API, environment and broker-cleanup
  follow-ups have explicit owners/triggers above. Preserve the separate
  ADR-0014 obligation and other documented coverage limits.
- Separate dependency-alignment evidence covers Release Matching and
  fixture publisher builds, startup/liveness, loopback HTTPS Lease
  GET/PATCH, conflict/stale rejection, CA/hostname verification, and a
  librdkafka mock cluster's asynchronous ACK, binary copy, next-offset
  commit and retained replay. These are not source-aligned current
  re-executions or substitutes for deployment/real-broker verification.

Real broker cases are excluded. Actual Kubernetes API interaction,
TSan, full high-resource envelopes, production latency/throughput, and
deployment certification are outside this verification scope.

Current policy-scan evidence:
`out/verification/native-clang-tidy/test-complexity-policy-181pg9ta/`
contains effective check lists, positive/negative fixtures, full scanner
log, source/config fingerprints and exact residual diagnostic comparison.
The separate live-worktree diagnostic comparison is recorded in
`out/verification/native-clang-tidy/risk-disposition-at8ec2_f/`
with command, fingerprints, compilation database digest, scan log and
full mapped comparison. It is not a substitute for the other task's
source-aligned functional verification.
Previous source-aligned regression and pre-policy verification evidence:
`out/verification/native-clang-tidy/batch-o-test-nfh7cibd/`
contains the final Native and sanitizer CTest results, diagnostic ledger,
mapped comparison, source hashes, bounded envelopes, repeated test
results and sanitizer compilation database.
The earlier runtime lifecycle evidence in
`out/verification/native-clang-tidy/batch-n-runtime-20261205-825ogvuk/`
contains Supervisor ABI comparison and Lease cancellation parity for
unchanged production sources. The previous coordinator ABI evidence is
recorded in
`out/verification/native-clang-tidy/batch-m-coordinator-20261205-vrdx_io8/`.
Matching Core FOK parity and ABI evidence are recorded
in `out/verification/native-clang-tidy/batch-l-core-20261205-plzenfxf/`.
Benchmark CLI parity is recorded in
`out/verification/native-clang-tidy/batch-k-20261205-li8WEJ/`.
Dependency pins and transport evidence:
`out/verification/native-dependency-alignment-20261205-fECtp1/`.
