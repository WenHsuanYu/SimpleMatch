# Native clang-tidy remediation plan — Issue #210 (historical)

Status: Completed and superseded by the final [modernization and risk disposition](native-clang-tidy-modernization-20261205.md). Issue #210 is closed/completed. The dated plans and verification gates below are historical; current policy is the [Native static-analysis reference](../../reference/native-static-analysis.md) and ADR-0021.
Local-only applicability (2026-12-01): the existing advisory analysis and
individually justified Native design fixes may be reviewed without executing
Staging/Production or a full Local Kubernetes workload. This remediation plan
does not itself authorize mass `-fix`, policy changes, staging, committing or
pushing in the current documentation-review session; the current working-tree
ownership and explicit Git permissions take precedence over its dated batch recipe.

## Measurement contract

The 2026-11-27/28 source-scoped local measurements used LLVM clang-tidy
21.1.8 against the full messaging compilation database. The current hosted
`.github/workflows/ci-native-clang-tidy.yml` pins LLVM 21.1.6; its warning
counts must not be compared with the historical 21.1.8 results without a
controlled source, configuration and analyzer-version baseline.
Analyze exactly the Git-tracked handwritten `matching-engine/src/*.cpp` and
`matching-engine/tests/*.cpp` entry points (33 TUs at this baseline), including
diagnostics in project-owned headers. Exclude the three generated protobuf
translation units as entry points and do not modify generated or vendor code.

Count one diagnostic identity per `(relative path, line, column, full combined
check tag)`. This deduplicates header warnings repeated by different TUs.
Do not add counts for both names in a combined diagnostic such as the magic
number checks. Also report emitted warning occurrences and the number of
distinct combined check tags. Keep the compilation database SHA-256, source
fingerprint, Clang version, original log, and analyzer exit status together.

The 2026-11-27 source-aligned pre-batch result was **1,144 unique sites**,
**3,922 owned emissions**, and **34 combined check tags**, with **33/33 TUs**
and no parser errors. The exact subsequent result and by-check delta belong
in the follow-up verification record; the older 1,151-site count belongs to
a different source state and must not be used to calculate this batch's gain.

The verified post-first-batch result is **922 unique sites**, **3,700 owned
emissions**, and **34 combined check tags**. The net reduction is **222 unique
sites (19.4%)** and 222 emissions. The `misc-include-cleaner` count fell
from **323 to 101**; the other check counts did not increase. Normalized
`(source, check tag, warning message)` multisets found zero new sites.
The complete 34-check risk dispositions and representative final locations
are in
[`native-clang-tidy-issue-210-remaining-20261127-checks.csv`](../../verification/archive/native-clang-tidy-issue-210-remaining-20261127-checks.csv).
The exact 922-site local ledger is retained under
`out/verification/clang-tidy-210-bulk-20261127/after-sites.csv`.

The subsequent **Direct Include** batch against local source HEAD
`5d14af2f150e6f4293fbb30b9790ea035fae8002` reviewed all 101
remaining include diagnostics, accepted 32 portable direct include
additions and six unused include removals, and confirmed a fresh
**33/33-TU final result of 855 unique sites, 3,633 emissions and 34
combined check labels**, with zero introduced warning identities.
`misc-include-cleaner` fell from 101 to **34**. The analysis and 101-row
decisions are in
[`native-clang-tidy-issue-210-direct-includes-20261127.md`](../../verification/archive/native-clang-tidy-issue-210-direct-includes-20261127.md)
and its linked CSV ledgers. These are different source states; do not
calculate the second batch's reduction from the original 1,144 baseline.

The subsequent **Magic Numbers** batch against local HEAD
`530587e0b3d1ea1568b35108a3179b660cbf7c1e` reviewed all **459**
combined-check unique sites and extracted **31** private production
identity, checksum and fixed-format constants. Its fresh 33/33-TU scan
reported **824 unique sites, 3,602 emissions and 34 combined check
labels**, with Magic Numbers reduced from 459 to **428** and no new
normalized warnings. An all-TU Magic-only `--export-fixes` produced
639 emissions but **zero proposed replacements**; the scoped `-fix`
attempt also applied zero edits. Reviewed manual `constexpr` changes
and the provisional classification of all 459 initial sites are in
[`native-clang-tidy-issue-210-magic-numbers-20261127.md`](../../verification/archive/native-clang-tidy-issue-210-magic-numbers-20261127.md).
Each reduction is calculated only from that batch's own current-source
baseline.

The subsequent **B2 production Magic Numbers** batch starts at local HEAD
`6f6f7b982dc8bfa4e478e05d3971d0d472d2e6f3`. A fresh before-and-after
33/33-TU LLVM 21.1.8 scan reduced **824 → 774** unique sites and
**3,602 → 3,552** emissions (34 combined check labels remain), with Magic
Numbers **428 → 378**. All **50/50 production** Magic sites in eight `.cpp`
files were replaced by private value/type-preserving `constexpr` constants;
the residual Magic cohort is **365 test/benchmark sites + 13 public-header
sites**. Every non-Magic check count is unchanged; zero actual new normalized
findings were introduced. The Magic-only 33-TU export produced **608 warning
emissions, zero fix-it replacements**, and the scoped real `-fix` was a no-op.
The site ledger, source hashes, both complete Debug/Sanitizer test reports,
dual independent reviews and retrospective are recorded in
[`native-clang-tidy-issue-210-magic-b2-20261127.md`](../../verification/archive/native-clang-tidy-issue-210-magic-b2-20261127.md).

The subsequent **B3 test/benchmark Magic Numbers** wave starts at local
HEAD `3997b4da96dec6c6b68e4007de53f67dad3efa62`. The source-aligned
LLVM 21.1.8 33-TU full analyzer reduced **774 → 719 unique sites**,
**3,552 → 3,497 emitted warnings** and **378 → 323 Magic Numbers**, with
34 combined check labels and no new actionable diagnostics. The test
Magic cohort is now **310** (55 fixed, 11 specifically retained independent
oracle sites, 299 deferred to future per-site adjudication), and the
public-header cohort stays **13**. All changes are private fixture values
in three `matching-engine/tests/` sources; the independent GTest assertions,
Kafka fixture validator and legacy replay checksum seeds remain unchanged.
The full 365-site ledger, deterministic benchmark/CLI comparisons, zero
fix-it evidence, two-axis review and retrospective are in
[`native-clang-tidy-issue-210-magic-b3-20261128.md`](../../verification/archive/native-clang-tidy-issue-210-magic-b3-20261128.md).

The **B3 deferred test Magic Numbers** follow-up starts at local HEAD
`4e62d89004b08169f0a4c55766ace1bdbd18c49d`. All **299/299**
previously unresolved test-source sites were confirmed against a fresh
33/33-TU baseline and individually adjudicated: **129** safe fixture and
workload values were replaced by private/local typed `constexpr` names
across 13 tests; **170** remain as explicit Kafka-offset/ACK/replay,
Lease timing, adversarial or independent protocol/test oracles. The
source-aligned final analyzer reduced **719 → 590 unique sites**,
**3,497 → 3,368 emitted warnings** and **323 → 194 Magic Numbers**.
All other check counts stayed unchanged; zero real new normalized
diagnostics. Magic now comprises **181 reviewed test literals** (11
from the first B3 wave plus 170 retained here) and **13 public-header**
positions. Both complete Debug/ASan-UBSan CTest suites had 213 PASS and
two Broker-only SKIP; excluded memory-envelope test binaries separately
ran five PASS and one opt-in SKIP each. The new 299-row ledger,
verification and retro are recorded in
[`native-clang-tidy-issue-210-magic-b3-deferred-20261128.md`](../../verification/archive/native-clang-tidy-issue-210-magic-b3-deferred-20261128.md).
The previous 55-site B3 wave and this 129-site follow-up are distinct
source-aligned batches and their reductions must not be double-counted.

The subsequent **C1 public members** batch starts at local HEAD
`caca15c1f13e05af4091d04f66c16ee4dc27232b`. All **134/134**
`misc-non-private-member-variables-in-classes` sites were identified
against current source and assigned owning-type-specific dispositions:
**13** internal Native owner-state fields, **37** test fake state fields,
and **one** test-local checksum accumulator were safely encapsulated.
The remaining **79** externally consumed aggregate fields and **four**
private nested aggregate value wrappers are deliberately retained to
preserve designated/brace initialization, direct DTO access, wire and
ABI-sensitive semantics. No public header was changed and no suppression
was added. The source-aligned final analyzer reduced **590 → 538 unique**
diagnostics and **3,368 → 3,316 warning emissions**: **51 C1 sites** cleared
(134 → 83) and one preexisting `misc-use-internal-linkage` hint ceased to
apply to the now-friended Kafka callback (3 → 2). The original **194 Magic**
sites and the other check families remained unchanged, with **zero new
normalized warnings**, **zero parser errors**, and **34 combined check
tags** across 33/33 handwritten Native TUs. The caller/ABI comparison,
two-axis review, RED/GREEN checks, complete Debug/Sanitizer tests and
retrospective are in
[`native-clang-tidy-issue-210-public-members-c1-20261128.md`](../../verification/archive/native-clang-tidy-issue-210-public-members-c1-20261128.md)
and its 134-row site decision CSV.

| Current remaining diagnostic group | Unique sites | Main action |
| --- | ---: | --- |
| Combined magic-number checks | 194 | B3 intentional test examples (181) and B4 public ABI headers (13) |
| `misc-non-private-member-variables-in-classes` | 83 | Reviewed records (79) and nested aggregates (4); API redesign only |
| `misc-include-cleaner` | 34 | Review six provider/portability cases; do not force a fix |
| `readability-function-cognitive-complexity` | 59 | Refactor only with a public behavioral seam |
| All other 30 combined check labels | 168 | Separate ABI, memory, concurrency and tooling exceptions |
| **Total** | **538** | **No blanket suppression or automatic gate** |

## Risk-ranked execution program

**Phase A — Direct-header hygiene.** The mechanically reviewable
source-level fixes have been applied. Review the final 34 residuals as
provider-attribution or conditional-portability cases instead of forcing
`-fix`. Do not introduce `<bits/...>`, duplicate `json_fwd.hpp`, or remove
canonical libcurl and full JSON headers. Any further change requires a
source-specific public provider justification and both checkers remaining
green; `time.h` was rejected because it triggered another enabled check.

**Phase B — Semantically named constants.** Triage magic-number checks by
source and business contract. Extract repeated invariants as typed
`constexpr` constants only if the name clarifies semantics. Protocol IDs,
test or benchmark expectations, and boundaries can intentionally be literal;
do not hide independent test oracles behind shared implementation values.
The first batch removed 31 private identity and checksum sites. The B2 batch
replaced another 50 production-source magic literals while preserving their
HTTP, Lease, clock, Kafka and wire semantics. The two B3 test batches
cleared 55 and then 129 test-fixture sites. Their 181 reviewed retained
test sites are intentional examples or independent oracles, not an
unresolved mass-fix queue. The 13 public-header sites require separate
ABI-sensitive B4 review, not a global `-fix`.

**Phase C — Representation and ownership.** Review public fields, enum
size, special members, reference members, initializer defaults, and copies
per owning type. Require ABI/layout and caller analysis before changing an
aggregate, enum width, RAII lifetime, sentinel or move/copy behavior.

**Phase D — Concurrency, memory, and FFI.** Examine owning pointers, C
allocation, bounds, casts, unions, constness and linkage at the actual
boundary. Allocator instrumentation and vendor C APIs may require a
flagged operation; require explicit lifetime and locking evidence first.

**Phase E — Complexity and performance.** Rank complex functions by
criticality and measurement. Refactor one public seam at a time and
benchmark SPSC and publication hot paths. Complexity and padding warnings
do not prove a defect; smaller structs can worsen cache-line contention.

**Phase F — Remaining C++20 suggestions.** Review `modernize-use-*`,
readability, Google and `misc-*` cases individually. Require type/overload
equivalence. LLVM 21 range fix-its previously produced invalid trailing
commas; signedness, forwarding and overload changes need boundary tests.

Order phases by actual correctness risk and safe leverage, not solely by the
number of warnings. Phase A's safe bulk mechanical work is complete;
phases C–E generally require a smaller behavioral TDD slice.
If a phase discovers a P0/P1 correctness defect, prioritize the defect and
its contract test instead of pursuing warning-count reduction.

## Next high-yield implementation waves

1. **B3 — Reviewed intentional test/benchmark Magic Numbers (181 sites).**
   Both B3 fixture waves completed (55 and 129 removals). The previously
   deferred 299 sites have a per-site disposition, with 170 intentionally
   retaining concrete test offsets, ACK/commit progress, Lease clock
   examples, invalid inputs and independent protocol checks; the earlier
   eleven checksum/validator sites are also retained. Do not run
   `clang-tidy -fix` or extract these residuals into shared implementation
   constants. A later change requires a separately grounded, stronger
   public behavioral test oracle, then a narrow new RED/GREEN wave.
   Preserve explicit scenario numbers when their independently readable
   values document the tested failure boundary. Check opt-in target
   inclusion and keep approval gates for high-load memory profiles.
2. **B4 — Public-header Magic Numbers (13 sites).** Inventory aggregate
   layouts, array capacities, enum representations, constexpr ODR use and
   dependent callsites, then review **at most 3–5 sites per ABI wave**.
   Freeze sizeof/alignof/offset assertions, public strong symbols and binary
   fixtures before touching a header. Require focused RED/GREEN and compile
   all dependent native targets. It is valid to retain an exposed protocol
   literal if a named public constant would create new ABI or API coupling.
3. **C1 — Reviewed public member dispositions (83 retained sites).**
   The 134-site C1 batch has completed its owning-type review and the 51
   value-preserving internal/test-field encapsulations. The remaining 79
   externally consumed aggregate fields and four internal nested value
   wrappers are intentional representation/source-interface contracts,
   not an unexamined future mass-privatization queue. Require separately
   approved interface redesign and end-to-end caller, aggregate
   initialization and ABI tests before revisiting a retained location;
   use only narrow 10–20-site owning-type waves for such redesign.
4. **E1 — Complexity (59 sites).** Rank production Matching order,
   publication, replay, and Lease state machine functions separately from
   GTest macro-expanded complexity. Use **one public seam per wave** with
   semantic test oracles and perf baselines, not a 59-site cosmetic batch.
   Preserve effect admission, deterministic replay and fail-closed order;
   rerun sanitizer and representative allocation/latency checks.
5. **A3 — Provider attribution (34 sites).** Maintain the 34-site
   classification ledger. Check LLVM/standard-library/vendor provider
   behavior with small read-only reproductions, not new repo fixtures.
   Seek explicit per-site approval for an intentional residual or genuine
   analyzer false positive. Do not add blanket NOLINT or vendor subheaders.
   Triage the remaining 34 in **up to six provider families** before any
   additional include edit; keep canonical system, libcurl and JSON headers.
6. **D1/F1 — Remaining 168 sites.** Prioritize ownership, lifetime,
   enum representation, raw-memory and Kafka/Lease FFI issues by severity,
   then smaller modernize/readability cases. First classify every check and
   source owner, then run **10–20 candidate-site batches** only where fix-its
   have individually verified destination paths and contracts. Evaluate
   each auto fix with ABI, SPSC allocation/locking and wire compatibility.
   Do not batch a type/layout change with cosmetic analyzer cleanup.

The initial broad triage table is not a per-site ruling. Track each new
wave as `CONFIRMED_DEFECT`, `INTENTIONAL`, `TOOL_FALSE_POSITIVE` or
`UNVERIFIED` at exact current-source locations; record the decision owner,
verification evidence and remaining count. Maintain Issue #210 as OPEN
until its required per-check/source disposition is independently approved.

## Mandatory batch gates

1. Freeze the actual source inventory, Git status, check policy and full
   compilation database. Confirm generated protobuf headers and includes
   exist. Count all 33 TUs and record complete raw diagnostics before edits.
2. Export fix-its without mutation. Classify **every proposed replacement**
   as APPLY, RETAIN, DEFER, or UNSUPPORTED with its check, source, destination
   and reason. Do not equate a suggested fix with a correctness proof.
   If the selected rule emits no replacements, document that limit and
   implement only individually reviewed value-preserving changes. A
   no-op `-fix` invocation does not count as automated remediation.
3. Limit `clang-tidy -fix` to reviewed check names, diagnostic lines and
   source-owned targets. Do not use whole-repository `-fix`, `-fix-errors`,
   blanket `NOLINT` or repository-wide formatting. Stop if a replacement
   escapes its approved file or changes code outside the reviewed seam.
4. For pure include/format edits, use the diagnosed warning as RED and the
   selected analyzer check as GREEN; retain existing public CTests as behavior
   owners. For behavior, ownership, layout or concurrency changes, first
   create a failing test at the agreed public seam before implementing.
5. Run source-aligned Debug and ASan/UBSan builds and complete CTest suites.
   Run TSan where locks or SPSC behavior changed; run actual Kafka and Lease
   contract tests where those boundaries changed. Report Broker-dependent
   SKIPs explicitly, never as PASS.
6. Rerun the **full** analyzer on the final source, verify all 33/33 TU
   progress lines and absence of parser errors, and record exact post-fix
   unique sites/emissions/check counts. Compare per-check counts and inspect
   newly introduced diagnostics; line movement alone is not a new defect.
   Wording such as `default destructor` versus `destructor` may differ
   across TUs: prove the structural file/line/column/check identity before
   calling it an introduced diagnostic or canonicalizing its description.
7. Run an independent Standards and Spec review including Fowler design
   smells, then retro. Check existing temporary test artifacts were removed.
   Stage only the approved batch; preserve all other WIP. Commit locally on
   the current `master`, without pushing.

## Size and closure criteria

For header-only work, keep each independent reviewed batch to at most
approximately 20 TUs and 100 proposed additive replacements, with no
changes outside includes. For higher-risk phases, scope to one component
and one public behavioral seam per RED/GREEN cycle. Each batch must leave
its own source-aligned baseline, final residual count, risk dispositions,
actual tests, and Git provenance; never splice evidence from different
HEADs or Clang versions.

Per-site classification must distinguish `CONFIRMED_DEFECT`, `INTENTIONAL`,
`TOOL_FALSE_POSITIVE`, and `UNVERIFIED`. A category-level DEFER does not
certify every site in that category. Do not close Issue #210 merely because
the total falls: its remaining per-check and representative source-site
triage acceptance criterion requires an explicit, reviewable disposition.
The Google leading-return exception, all seven enabled check families,
and report-only CI behavior remain unchanged without separate approval.
