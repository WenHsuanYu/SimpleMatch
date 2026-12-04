# PMD quality-policy rollout (historical record)

Status: accepted. Amended 2026-08-03, 2026-11-16 and 2026-12-03 (rules, coverage and governance).

Historical toolchain note: the Gradle 9.6.1 statement below records the
original PMD adoption decision. The current repository wrapper uses Gradle
9.7.0. Keep the approved PMD ruleset and developer-approval policy separate
from this historical version rationale.

Adopt PMD 7.24.0. The Gradle 9.6.1 wrapper officially supports no higher PMD version.
Analyze production Java only. Use the explicit ruleset in `config/pmd/simplematch-design.xml`.
Disable the default PMD rulesets. Each module's `pmdMain` task and the repository's `staticAnalysis`
lifecycle enforce every `<rule ref>` in that XML.

Do not use broad baselines. Keep compatibility exceptions narrow. Document each exception.
Track each exception. This policy separates PMD adoption from a future Gradle upgrade and keeps
refactoring debt visible across the codebase.

## Historical 2026-08-03 amendment

The initial rollout used five design rules. The 2026-08-03 amendment adopted 47 explicit rules in
the XML. The XML was the single source of truth, and the former `PmdPolicy` test checked a fixed
count. Gradle passed the XML directly to PMD. The fixed count was later retired by the
developer-approval governance amendment below; it is not a current requirement.

## Historical single-ruleset consolidation amendment

At consolidation, `config/pmd/simplematch-design.xml` retained its then-current 47 rules and
configuration, including PMD's default `ExcessiveParameterList` threshold. The original
instruction prohibited any agent modification. The repository retired the temporary
`config/pmd/completed-parameter-safety.xml` file and the later Checkstyle task, `parameterSafetyMain`.
PMD is now the only automated parameter-count gate. Checkstyle has no `ParameterNumber`
configuration or dedicated parameter-safety task.

Checkstyle, PMD, SpotBugs, and Error Prone block builds with findings. Error Prone completed its
two-stage ratchet. First, the implementation removed the existing warnings. Then it removed
`allErrorsAsWarnings`. `ErrorPronePolicyTest` proved that a finding fails the ordinary build
lifecycle. Generated source handling stayed unchanged.

On 2026-08-03, the closure slice added private constructors to five Spring Boot entry points.
This completed Issue #22's Checkstyle suppression review. The suppression file now retains only
the generated-source boundary. The slice also removed the `FutureReturnValueIgnored` source
suppression. It used `@CanIgnoreReturnValue` to declare that callers could ignore the compatibility
publisher's fire-and-forget return value. The repository later deleted that publisher, so the
exception no longer appears in production source.

The implementation satisfies the technical criteria for Issues #21 and #22. GitHub status updates
follow the implementation commit. This specification includes Error Prone cleanup and blocking enforcement.
It does not retroactively expand either issue.

## Owner-authorized design rule amendment (2026-11-16)

Issue #208 documents a skill-authored specification, independent review, and a rule-specific baseline.
The owner expressly approved a change to the single authoritative PMD ruleset, conditional on
writing the specification first. The earlier 47-rule freeze remains the historical policy.

The approved addition was `category/java/design.xml/MutableStaticState` with PMD 7.24.0 defaults.
The single explicit ruleset reached 48 references at this amendment. All earlier references and
thresholds were preserved; 48 is a dated observation, not a permanent required rule count.
Keep `ExcessiveParameterList` with its default threshold of ten as the sole parameter-count
check. No second ruleset, category-wide import, or new Checkstyle parameter check is permitted.

The new rule reports non-private, non-final static field declarations. It does not detect
private mutable static fields or mutation through a final field holding a mutable object.
An isolated production-Java PMD baseline found zero violations across the selected Gradle
`pmdMain` tasks. A disposable public static non-final field caused the owning `pmdMain`
to fail with exactly one `MutableStaticState` finding. Private static and public static
final examples passed. These fixtures were never part of production source.

This is a narrow, separately approved exception to the former no-edit instruction, not
general permission to change the PMD policy. Future changes require their own rationale,
rule-specific baseline, acceptance tests, and owner approval.

**Rollback:** If the new rule causes verified false positives, compatibility regression,
or an unrecoverable quality-gate failure, preserve the original finding and source identity.
Under a separately developer-approved rollback, remove only the affected rule from the canonical
XML. Do not restore a fixed-count constant or assume that the current count is still 48. Update
the current policy document and append the rollback decision to this ADR. Re-run the relevant
structural policy test and `staticAnalysis`. Do not revert other rules, add a broad suppression,
or change a threshold solely to obtain a passing result.

## Developer approval for every PMD policy change (2026-11-16)

The single XML ruleset remains authoritative, but **its number of rules is no longer frozen**.
There is no parallel Kotlin list or fixed numeric expectation. The active rule count comes only
from the rule references in the XML. A previous approval does not approve later changes.

Before changing any rule reference, threshold, priority, property, or exclusion, obtain explicit
approval from the responsible human developer for the exact proposed change. Record the
developer, date, approved before/after rule settings, motivation, impact and false-positive
review, validation plan, and rollback conditions in the owning Issue or ADR. A passing build,
an approved historical change, or an agent's own assessment never substitutes for approval.

Do not introduce another ruleset, implicit PMD categories, or a second parameter-count gate.
`ExcessiveParameterList` remains the sole parameter-count rule under the current policy.
The `PmdPolicy` helper and fixed-count assertion were retired because PMD already consumes the
canonical XML directly. A count-independent structure test retains the non-empty, unique
Java-reference and parameter-owner checks without freezing an individual historical addition.

## Explicit FQN rule authorization (2026-12-03)

The maintainer explicitly requested Checkstyle `UnnecessaryFullyQualifiedType` and PMD
`UnnecessaryFullyQualifiedName` on 2026-12-03. PMD 7.24.0 already enables the requested rule
through `config/pmd/simplematch-design.xml`, with its default static-field and static-method
reporting; its rule reference and settings remain unchanged. No duplicate PMD rule was added.

Checkstyle first introduced `UnnecessaryFullyQualifiedType` in 14.1.0. The approved addition
requires upgrading the shared Checkstyle version from 13.9.0 to 14.1.0, updating the affected
module dependency locks, and adding one TreeWalker rule in the existing configuration. The
existing `maxWarnings = 0` and source scope remain intact. Checkstyle rejects unnecessary
package-qualified type references even when no import exists, while PMD detects names made
redundant by an existing import and also handles static member qualifiers.

Acceptance required verifying that a redundant `java.util.List` with an ordinary `List` import causes
both analyzers to fail, and that distinct `java.util.Date` and `java.sql.Date` references are
permitted where the simple name would be ambiguous. Existing legitimate name collisions must
retain correct Java symbol binding; a static-analysis warning does not authorize changing
protobuf/FIX types, annotation semantics, or overloaded method resolution. Resolve findings
through separately reviewed source refactoring; do not add broad suppressions, weaken the
blocking gate, or rewrite the PMD rule. If the Checkstyle rule proves incompatible, seek
separate owner approval for any policy rollback and preserve the original evidence.

The local disposable positive fixture triggered exactly one
`UnnecessaryFullyQualifiedType` and one `UnnecessaryFullyQualifiedName` diagnostic, failing
the respective Gradle tasks; after shortening `java.util.List`, both tasks passed while
the `java.util.Date`/`java.sql.Date` collision remained qualified. The fixture was removed.
The initial repository `staticAnalysis --continue` baseline then recorded **55 new Checkstyle
diagnostics across 12 failed tasks**, including the explicitly covered Kubernetes test
sources. No PMD task failed. This is a migration backlog, not a passing static-analysis
result. The existing blocking checks remain enabled pending source-level resolution.

## Owner-authorized handwritten Java coverage (2026-12-03)

The maintainer subsequently approved extending static analysis to **all project-owned Java**,
including tests and reusable test fixtures, while excluding third-party code and all generated
Java (especially protobuf). This changes analysis scope only: the Checkstyle/PMD rules,
SpotBugs severity and all existing blocking CI gates remain unchanged. Source-set-specific
Checkstyle and PMD tasks read `src/<sourceSet>/java` and exclude recognized generated/vendor
subdirectories. SpotBugs checks the corresponding compiled handwritten classes. The root
`staticAnalysis` and module `check` lifecycles depend on every configured source-set task.
Error Prone already checks handwritten Java compilation; generated compilation remains excluded.

The earlier Kubernetes-only test-source allowlist and its obsolete SpotBugs include filter were
removed. For protobuf contracts, generated and handwritten classes may have identical package
names. The selector attributes compiled top-level and nested classes to declarations parsed from
the owned Java source files and validates each compiled class's `SourceFile` attribute. Generated
classes remain available as resolution dependencies; only attributed handwritten classes are
analyzed. The previous broad SpotBugs `*.generated.*` package exception was removed because
ownership is established from source files, not Java package names.

The RED/GREEN Gradle TestKit fixture verifies main, test and testFixtures task inputs, including
negative `generated` and `vendor` cases, deliberate same-basename collisions, nested, local,
anonymous and secondary classes, an extra Java source root and source set, and explicit
source exclusions. The nested provenance check follows actual `InnerClasses` and
`EnclosingMethod` ownership; a literal `$` in a vendor top-level type name is not nesting.
The Error Prone fixtures verify owned-source enforcement even under a `vendor` ancestor and
exclusion of external source roots. A root `staticAnalysis --dry-run` confirms test and
testFixtures analyzers are scheduled. Generated and handwritten protobuf classes were separately
checked against the real SpotBugs output. A source-bound SpotBugs target inspection selected
25 handwritten contract classes, including nested types, while excluding generated
`MatchingEvent` and protobuf `Side`. Findings exposed by widening analysis must be resolved
through source changes and case-specific reviews; do not silence or remove any blocking task to
complete this migration. A rule-scope rollback requires new human approval.

The first full-scope `staticAnalysis --continue` run failed 64 tasks. Current XML reports count
1,314 Checkstyle diagnostics (46 main, 1,256 test, 12 fixtures), 355 PMD diagnostics (352 test,
3 fixtures), and 103 SpotBugs bug instances (1 main, 102 test): **1,772 findings total**.
The subsequent full-scope scan reported **61 failed tasks and 1,650 findings**: 1,211 Checkstyle
(41 main, 1,158 test, 12 fixtures), 336 PMD (333 test, 3 fixtures), and 103 SpotBugs
(1 main, 102 test). Both are point-in-time snapshots of the dirty worktree,
not a passing acceptance gate. SpotBugs also reports one missing
external type, `com.codahale.metrics.health.HealthCheckRegistry`, for Unified Market Data tests;
that analyzer limitation remains unresolved even with source-set runtime dependencies available
for auxiliary resolution. The newly covered handwritten `FinalMatchingEventEnvelope.event()`
triggers `EI_EXPOSE_REP` against an immutable protobuf message; any source change or narrow
exception requires case-specific contract evidence and approval. No analyzer was disabled,
no existing finding was suppressed, and full local `verifyAll` was not claimed.

## Maintainer-authorized category policy and FQN source-lint retirement (2026-12-03)

The maintainer superseded the previous individually enumerated PMD-rule policy: configure PMD
7.24.0 by entire category rulesets instead of selecting each rule by hand. The canonical
`config/pmd/simplematch-design.xml` now imports `errorprone`, `bestpractices`,
`multithreading`, `performance`, `security`, and `design`, plus `codestyle` to preserve
the previous PMD code-style coverage. The maintainer's later 2026-12-03
approval explicitly excludes `CommentDefaultAccessModifier` and `UseExplicitTypes`
from `codestyle`, and `LawOfDemeter`, `InvalidJavaBean` and
`LoosePackageCoupling` from `design`. `LawOfDemeter` is not treated as a
reliable syntactic proxy for object ownership in DTO, builder and framework
access chains. No JavaBeans package or PMD package/class access contract is
configured for the other two design exclusions. No `multithreading` rule is excluded;
the J2EE-oriented `DoNotUseThreads` is potentially inapplicable to this application's
explicit thread ownership, but was left at its PMD default pending separate approval.
All other rule defaults remain in force; no blanket DTO/JPA or concurrency
exception was introduced. Category imports activate additional rules in PMD 7.24.0 and may change when
the pinned PMD version is deliberately upgraded. The earlier restriction against category
imports and the 48-rule inventory remain historical, no longer normative.

SpotBugs now explicitly uses `Effort.MAX`, `Confidence.MEDIUM`, and the pinned FindSecBugs
plugin (1.14.0), without enumerating detector IDs or weakening report failures. The five
previous symbol-scoped `EI_EXPOSE_REP2` filters remain; no new SpotBugs suppression was added.
Checkstyle remains based on Google Java Style, with the previously customized checks and
source exclusions; its warning threshold remains zero. Existing Error Prone policy remains
blocking. A change in the activated rule set is **not** a passing `staticAnalysis` claim;
the earlier 1,650 findings and Unified Market Data SpotBugs missing-class report remain
prior-worktree evidence, and the new category/FindSecBugs configuration has not received a
complete acceptance run.

The maintainer also requested the complete retirement of the *ast-grep/Python-defined*
Java FQN restriction. The custom FQN rule YAML, examples, precision JSON, Python verifier,
dedicated Gradle task and FQN-only remediation document were removed. Existing ast-grep
deprecated-API and auto-commit rules remain available through optional local `sourceLint`.
This retirement does not remove Checkstyle's separately approved
`UnnecessaryFullyQualifiedType` or the PMD `codestyle` category's
`UnnecessaryFullyQualifiedName` check; those are different analyzers and rule owners.
