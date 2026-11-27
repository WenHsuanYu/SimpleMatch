# Native clang-tidy remediation plan — Issue #210

Status: Proposed follow-up batches; the analyzer remains advisory. This plan
does not authorize a rule-policy change or a deployment. The owning issue
remains open until its source-specific dispositions are independently reviewed.

## Measurement contract

Use LLVM clang-tidy 21.1.8 against the full messaging compilation database.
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
[`native-clang-tidy-issue-210-remaining-20261127-checks.csv`](../verification/native-clang-tidy-issue-210-remaining-20261127-checks.csv).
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
[`native-clang-tidy-issue-210-direct-includes-20261127.md`](../verification/native-clang-tidy-issue-210-direct-includes-20261127.md)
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
[`native-clang-tidy-issue-210-magic-numbers-20261127.md`](../verification/native-clang-tidy-issue-210-magic-numbers-20261127.md).
Each reduction is calculated only from that batch's own current-source
baseline.

| Current remaining diagnostic group | Unique sites | Main action |
| --- | ---: | --- |
| Combined magic-number checks | 428 | Review domain meaning and independent test oracles |
| `misc-non-private-member-variables-in-classes` | 134 | Verify record/aggregate contract and ownership |
| `misc-include-cleaner` | 34 | Review six provider/portability cases; do not force a fix |
| `readability-function-cognitive-complexity` | 59 | Refactor only with a public behavioral seam |
| All other 30 combined check labels | 169 | Separate ABI, memory, concurrency and tooling exceptions |
| **Total** | **824** | **No blanket suppression or automatic gate** |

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
The first batch removed 31 private identity and checksum sites; the
remaining 428 require another deliberate slice, not a global `-fix`.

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

1. **B2 — Remaining Magic Numbers (428 sites).** The triage inventory
   divides these into **365 test sites**, **13 public header sites** and
   **50 other production sites**. Review the 10 runtime configuration
   defaults with deployed overlay and CLI validation; do not silently
   change their types, units, or values. The 27 Kubernetes Lease/HTTP
   cases and remaining Kafka, ownership-clock and shutdown deadlines
   need public-seam contract tests and explicit backoff/fencing rationale.
   Review the five command-decoder/runtime-observation digest cases as a
   separate wire validation slice. For tests, distinguish fixture setup
   from independent expected values; preserve protocol literals that
   demonstrate external behavior. Only extract a helper after its meaning
   is shared across independent cases. The 13 public-header sites require
   ABI, aggregate/layout and dependent-caller review. Work in 10–20
   individually approved production locations per low-risk slice;
   avoid an automated batch because these checkers offered **0 fix-its**.
   Every behavior-sensitive change needs public-seam RED/GREEN evidence.
2. **C1 — Public aggregates (134 sites).** Inventory all downstream
   construction, serialization, ABI/layout, C++ aggregate initialization,
   and FFI use before encapsulation. Separate deliberate POD/value records
   from mutable owner objects. Do not globally make fields private: a
   source-level change must have independently verified caller migration.
3. **E1 — Complexity (59 sites).** Rank production Matching order,
   publication, replay, and Lease state machine functions separately from
   GTest macro-expanded complexity. Identify a narrow lifecycle or public
   driver seam before extracting functions. Preserve effect admission,
   deterministic replay and fail-closed order; rerun performance and
   sanitizer checks after each change.
4. **A3 — Provider attribution (34 sites).** Maintain the 34-site
   classification ledger. Check LLVM/standard-library/vendor provider
   behavior with small read-only reproductions, not new repo fixtures.
   Seek explicit per-site approval for an intentional residual or genuine
   analyzer false positive. Do not add blanket NOLINT or vendor subheaders.
5. **D1/F1 — Remaining 169 sites.** Prioritize ownership, lifetime,
   enum representation, raw-memory and Kafka/Lease FFI issues by severity,
   then smaller modernize/readability cases. Evaluate each automatic fix
   with ABI, SPSC allocation/locking, and wire-compatibility contracts.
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
