# Issue #210 — C1 public member disposition, 2026-11-28

This batch starts from local `master` commit
`caca15c1f13e05af4091d04f66c16ee4dc27232b` and handles all **134**
`misc-non-private-member-variables-in-classes` owned diagnostic sites.
Issue #210 remains OPEN: the advisory baseline includes other checks and
the remaining public aggregates are intentionally not reclassified as
encapsulation defects. Unrelated Java/CDC/Kubernetes working-tree changes
are outside this batch and remain untouched. No push or deployment is part
of the work.

## Contract and RED baseline

Sources of truth: [`AGENTS.md`](../../../AGENTS.md),
[`docs/development/development-workflow.md`](../../development/development-workflow.md),
[`docs/reference/native-static-analysis.md`](../../reference/native-static-analysis.md),
and the [Issue #210 remediation plan](../../plans/archive/native-clang-tidy-issue-210-remediation-20261127.md).
Preserve C++ aggregate initialization and public member source API,
externally visible symbols, deterministic matching bytes/order,
dual SPSC rings, Kafka ACK-before-commit and recovery, Lease fencing,
fail-closed and independently specified test expectations.

LLVM **21.1.8**, the unchanged advisory `.clang-tidy` policy and the full
messaging `compile_commands.json` are used for 33 Git-tracked handwritten
Native `.cpp` analysis entry points (not generated protobuf sources).
The immediately preceding B3 source-aligned `after-sites.csv` is the frozen
baseline: **590 unique diagnostics, 3,368 owned warning emissions, 34
combined check tags, 134 C1 unique sites**, with zero parser errors.
All 134 original path/line/column/check identities were checked against
this batch's initial source state before edits. The retained initial Git
HEAD, status, source hashes and analyzer/database hashes are under
`out/verification/clang-tidy-210-c1-20261128/`.

The exploratory C1 full analyzer attempts overlapped and subsequently
encountered source edits, and are explicitly marked invalidated in the
run-owned directory. They are **not** presented as a new before baseline.
Only the preceding verified B3 ledger and the final stable-source C1
scan may be used in the before/after comparison.

## Complete owning-type C1 adjudication

The associated [134-row site ledger](native-clang-tidy-issue-210-public-members-c1-20261128-sites.csv)
records exact original positions, owning types, decisions and reasons.

| Decision | Sites | Consequence |
| --- | ---: | --- |
| Private state of internal Native non-aggregate owner types | 13 | Source-private `Book`, Kafka callback delivery state and producer implementation |
| Private test fake controls and observations | 37 | Five driver fakes, replay consumer, affinity objects and Kafka fixture callback |
| Private test-local independent checksum accumulator | 1 | Preserve 64-bit algorithm and all independent checksum expectations |
| Retain public data/aggregate source API | 79 | Core command/event/UUID/fixed-text, replay/Lease data structures and protocol-boundary records |
| Retain internal nested value aggregates | 4 | Compact typed clock/identity/publication wrappers and direct brace initialization |
| **Total** | **134** | **51 changed, 83 retained after explicit review** |

The public Core command/event and identity records are not interchangeable
with mutable owner objects. They are consumed by direct member access,
designated or brace aggregate initialization, encoding, malformed-input
tests, baseline persistence, and checksum/capacity inspection. Making their
fields private and adding getters is a source/API break, even if the
`sizeof` of the resulting class happens to stay the same. The four
internal nested wrappers are aggregate value carriers used by direct
brace construction; no independently proven invariant improvement was
found to justify disturbing that interface. No suppression was added.

The 13 `.cpp` production fixes keep member order, explicit constructors,
vector capacity reservation, atomic memory orders, producer/callback
destruction order and exact owning access. Both `Book` and the publisher
`Implementation` remain `struct` definitions, matching their `struct`
forward declarations in public headers. Narrow owner/callback friendships
provide private access without exporting new API. The test fixture changes
use explicit enqueue/configuration/failure-injection methods and const
observations; they preserve the old Kafka offset and ACK oracles, recorded
invocation order, failure timing, and expected assertions. The test-local
checksum has private `value_` storage and a const `value()` accessor;
the FNV arithmetic and seed are unchanged.

## Verification and final analyzer

The RED signal is the 134 original warning identities plus preexisting
public tests of Matching order/encoder output, Kafka progression,
deterministic replay, Lease/fail-closed, capacity and independent checksum
behavior. The GREEN gate is the targeted C1 analyzer per owning type,
the unchanged public-observable assertions and complete source-aligned
Debug/ASan-UBSan native test suites. No implementation-coupled temporary
test was added merely to assert that members became private.

The complete post-review **Debug and ASan/UBSan** Native CMake builds and
CTest suites each passed **213 cases, with two Broker-only SKIPs and zero
FAIL** (215 enumerated cases in each configuration). Both explicitly built
and executed the `EXCLUDE_FROM_ALL` capacity-envelope target: each ran
**5 PASS** and retained one disabled manual high-load case. Both explicitly
built and executed the excluded memory-envelope target: each ran **5 PASS**
and **1 SKIP** (the high-memory constructor requires explicit approval),
with one further disabled profile not executed. No full 150-book
4096-per-side high-load certification was started. The checksums from
ordinary capacity runs remained identical between configurations and
matched the prior source state.

The **final formatted-source 33/33-TU analyzer** exited zero with no parser
errors and zero new normalized warning identities. It confirmed:

| Diagnostic metric | Before | After | Change |
| --- | ---: | ---: | ---: |
| Unique owned diagnostic sites | 590 | **538** | **-52** |
| Owned warning emissions | 3,368 | **3,316** | **-52** |
| C1 unique public-member sites | 134 | **83** | **-51** |
| C1 emitted warnings | 1,868 | **1,817** | **-51** |
| `misc-use-internal-linkage` unique sites | 3 | **2** | **-1** |
| Combined Magic Number sites | 194 | **194** | 0 |
| Combined check tags | 34 | **34** | 0 |
| New normalized warning identities | — | **0** | 0 |

The one non-C1 reduction is the original `delivery_report` internal-linkage
suggestion. Its exact symbol remains exported and unchanged, but now the
callback must access a private delivery state through a narrow `friend`
declaration, so the advisory checker no longer offers its previous
internal-linkage rewrite. This is **not** an additional public-member fix.
No other check counts changed. An initial full post-scan exposed 20
new designated-initializer advisories on newly typed fake completion
injection calls; these were all corrected with explicit aggregate member
names, and the subsequent complete final scan shows only the original
two `modernize-use-designated-initializers` sites. The final site ledger
marks all **51** modified C1 locations `CLEARED_FINAL_33_TU` and all
**83** retained source identities `RETAINED_FINAL_33_TU`, with no pending
rows. The complete raw log (`after-final-v2.log`), normalized `after-sites.csv`,
per-check aggregates, empty new-warning ledger, source SHA validation,
build/CTest logs and exit statuses are retained in the run-owned directory.

The source-level changes do not alter strong defined symbols:
the Debug ingress and messaging libraries match the preceding symbol
ledgers **679/679** and **45/45**, with empty differences, respectively.
`git clang-format --diff HEAD --` on the seven touched C++ sources and
`git diff --check` found no remaining formatting/whitespace edits.

The two Broker-dependent CTest cases are expected to SKIP when no real
broker is configured. The opt-in memory constructor and disabled high-load
capacity profile must remain unexecuted without explicit resource approval.
No actual Broker certification, TSan, Hosted CI, Java suite or live
Kubernetes certification is claimed for this Native-only batch.

## `/code-review` and `/retro`

Independent Standards and Spec reviewers examined the seven-source
change against `caca15c1` and the Issue, including Fowler design smells.
The Spec reviewer found no concrete P0/P1/P2 defect and verified ACK,
recovery, Lease, checksum and aggregate API constraints. Standards found
one P2 from accidentally using `class` in two definitions with existing
`struct` forward declarations; both definition class-keys were corrected,
and the reviewer independently re-read and confirmed the P2 resolved.
No remaining blocking source issue was reported.

Retrospective lessons:

1. A public field diagnostic is not proof that a public value record needs
   accessors. Audit designated initialization, negative fixtures, layouts,
   wire encoding and callers first, and explicitly retain intentional
   aggregate semantics.
2. Match a private nested implementation's definition class-key to its
   existing forward declaration, even though GCC may compile both spellings;
   independently review warnings introduced by the remediation itself.
3. Test doubles benefit from explicit state setup, failure injection and
   read-only observations, but changes to test oracles or callback timing
   would void the original regression evidence. Keep all independent
   expected literals and order-of-effects assertions.
4. Preserve all owning-source hashes for a single full-TU run. An
   interrupted or source-mixed analyzer attempt is not a valid comparison
   even if it appears to print the expected number of warnings.
5. Excluded memory/capacity executables need explicitly scoped builds and
   tests in addition to normal CTest. Respect manual high-load opt-in
   boundaries; distinguish every real SKIP from PASS.
6. Deduplicate warning emissions by owned path/line/column/combined tag:
   a shared public header warning reported by many translation units is
   one source site, not dozens of independent defects.
7. Moving a test completion value from container `push_back({id, result})`
   to an explicitly typed fake `enqueue_completion()` parameter initially
   exposed 20 new `modernize-use-designated-initializers` diagnostics. Use
   `.publication_id` and `.delivery` names at the caller without changing
   the injected IDs or ACK result, then repeat **all 33 TUs**, not just the
   C1 check. A target-check-only GREEN is insufficient proof of no new
   advisory findings.

For later workflow improvement, consider a narrow Clang compilation
diagnostic for mismatched class-keys instead of adding another prose-only
style rule; verify compiler and preset support before enforcing it in CI.
Likewise, promote the existing source-hash and exact-site ledger checks
to a repeatable optional analyzer-report validation step, rather than
requiring each future agent to reconstruct log parsing by hand. These are
retrospective proposals only; neither changes the current CI gates.

The three historical temporary probe locations
`out/verification/clang-tidy-210-slice-20261127-1602/abi-probe`,
`out/verification/clang-tidy-210-slice-20261127-1602/default-result-asan`
and `out/verification/native-clang-tidy-issue210-fixit-20261127/abi-probe`
were checked absent. No new temporary source/test infrastructure remains.
