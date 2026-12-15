# Spec: Evidence-Gated PMD Design Policy Expansion

Date: 2026-11-16 (Asia/Taipei).
Method: `to-spec` for requirements and testing seams, `codebase-design` for module boundaries,
`code-review` for Standards/Spec review, and `research-with-sources` for PMD rule semantics.
Tracker: https://github.com/WenHsuanYu/SimpleMatch/issues/208

## Problem Statement

The repository documents code-smell avoidance and Java design constraints. Some requirements are
already checked by PMD, Checkstyle, SpotBugs, and Error Prone. Others are design heuristics that
cannot be checked reliably from syntax alone.

Adding every available code-smell rule would create overlapping quality gates, false positives,
and potentially unnecessary changes to domain and protocol code. The change needs an explicit
rule-selection process, observable enforcement, and a bounded verification cost.

## Solution

Expand the existing single PMD policy only with individually justified, evidence-backed rules.
Use the current production Java analysis seam and the existing `staticAnalysis` lifecycle.
Keep design heuristics in Skills or human review when no reliable static predicate exists.

The initial candidate is **`MutableStaticState`**, because exposed non-final static fields
permit unguarded reassignment. Its predicate is limited to **non-private, non-final static
fields**. It does not detect private mutable static fields or mutation through a final
reference to a mutable object. PMD says `AssignmentToNonFinalStatic` is not needed when this
rule is active. Treat that rule as a rejected duplicate unless independent evidence disproves
the overlap. Do not activate a candidate until a complete in-scope baseline shows that any
findings can be resolved without changing behavior.

`AvoidDuplicateLiterals` and `GodClass` are exploratory candidates, not part of the first
blocking slice. Do not add `LawOfDemeter` as a default blocking rule: legitimate DTO, protobuf,
builder, and adapter access chains make its signal ambiguous.

## User Stories

1. As a maintainer, I want one authoritative PMD rule list so that an agent cannot apply two
   conflicting design policies.
2. As a code contributor, I want a rule to identify unsafe exposed static state so that shared
   mutable ownership is visible before merge.
3. As a reviewer, I want each new rule tied to one concrete risk so that a name alone is not
   mistaken for proof of better architecture.
4. As a maintainer, I want a baseline inventory before enforcement so that existing code does
   not become non-buildable without an explained migration.
5. As a contributor, I want protocol constants and legitimate DTO access to remain valid so
   that design lint does not require artificial wrappers or magic-number suppressions.
6. As a module owner, I want all handwritten production Java modules checked through the same
   Gradle task so that code cannot bypass a new rule in one service.
7. As a test maintainer, I want positive and negative policy fixtures so that the rule is not
   considered active merely because its name appears in XML.
8. As a CI maintainer, I want the existing failure semantics and report upload retained so
   that a new rule cannot silently become advisory.
9. As a repository owner, I want parameter-count checks to remain owned by the existing
   `ExcessiveParameterList` rule so that no competing threshold is introduced.
10. As a reviewer, I want any new exception restricted to a named symbol and rationale so
    that broad suppression cannot hide quality regressions.
11. As an architecture maintainer, I want the previous 47-rule decision preserved in an ADR
    amendment so that the historical decision is not rewritten as if it never existed.
12. As a contributor, I want human-review-only smells clearly identified so that lint output
    does not claim to prove single responsibility, encapsulation, or domain ownership.
13. As a release reviewer, I want exact commands, source revision, and outcome recorded so
    that a passing quality check has a reproducible scope.

## Implementation Decisions

1. **Source of truth.** Use the existing explicitly enumerated PMD XML. Do not create a
   second ruleset, category-wide reference, duplicate parameter-count check, or new lint
   lifecycle that bypasses the existing Java quality plugin.
2. **First slice.** Evaluate PMD 7.24 `category/java/design.xml/MutableStaticState`
   with its default properties. Record every violation, its cause, false-positive status,
   and the effect of a proposed fix on public or persistence contracts.
3. **Preserve behavior.** Existing rules, parameters, generated-source exclusions, Java
   dependency versions, and the production/test boundary must remain unchanged.
4. **Rule acceptance.** A rule can become blocking only if its meaning matches the targeted
   risk, the existing production baseline is clean after safe fixes, and a test proves that
   a representative violation fails while a valid example passes.
   If safe activation requires unrelated production edits, reject or defer that candidate.
5. **Failure semantics.** Keep the current blocking Gradle and CI paths. Do not set
   `ignoreFailures`, raise `maxFailures`, or add a blanket exclusion to obtain a green result.
6. **Policy provenance.** Record the owner's authorization in a new ADR
   amendment. Retain historical policy decisions and their old rule count as history.
   Make the current count and permitted amendment procedure explicit in current guidance.
7. **Count invariant.** Update the policy-count constant and its existing test only when
   the ruleset actually changes. Keep the uniqueness, Java-only, and parameter-rule checks.
   Preserve the exact original 47 references and their properties. A single accepted new
   reference changes the count from 47 to 48, not to a derived or arbitrary number.
8. **Suppressions.** First try a correct source-level remedy. Any proposed exception
   requires the owner's explicit approval, a narrow scope, a local reason, and a retirement
   condition. A broad baseline or category-wide suppression is out of scope.
9. **Design review.** Keep duplicate logic, feature envy, data clumps, message chains,
   transaction ownership, and other context-dependent smells with the applicable Skills.
   A syntactic proxy is not equivalent to a design rule.
10. **Compatibility.** Do not change production behavior, public interfaces, database
    schemas, Kafka/FIX contracts, Docker resources, or Kubernetes acceptance semantics.

## Testing Decisions

The primary test seam is the existing production Java `pmdMain` task, aggregated by
`staticAnalysis`. The policy parser and its existing ruleset test provide a second, narrow
structural seam. Do not create a parallel gate solely to exercise the new rule.

The implementation must satisfy these acceptance criteria:

- **AC-01 — Spec first:** this specification and an independent Standards/Spec review exist
  before any change to the authoritative PMD ruleset.
- **AC-02 — Baseline:** record the tested PMD version, selected Java modules, candidate rule,
  all in-scope findings, and false-positive disposition before blocking activation. Run a
  temporary copy of the canonical ruleset with the candidate enabled through the existing
  Gradle `pmdMain` path, in an isolated disposable workspace. Do not commit a second
  ruleset or accept a lexical search as a PMD baseline.
- **AC-03 — Exactly one owner:** Gradle reads exactly one explicit PMD ruleset. No second
  checked-in or in-memory ruleset and no implicit default categories are added.
- **AC-04 — Invariant preservation:** the existing 47 rule references remain, the active
  rule list is unique, and only separately selected candidate references are added. Keep
  all prior rule properties and thresholds unchanged. If one candidate is accepted,
  update the policy-count constant and its test to 48 in the same change.
- **AC-05 — Parameter-count owner:** the existing `ExcessiveParameterList` threshold
  remains at its default threshold of ten and is the only parameter-count enforcement.
  Do not add Checkstyle `ParameterNumber`, `parameterSafetyMain`, or a second PMD owner.
- **AC-06 — Red/green:** a minimal Java fixture with a public or package-visible non-final
  static field fails the candidate rule. Private non-final static fields and public final
  static fields pass the candidate rule, documenting its actual limits. Preserve fixture
  evidence; retain a permanent test only if it protects a continuing rule contract.
- **AC-07 — Scope:** handwritten production Java is analyzed; generated and test sources
  retain the existing exclusions.
- **AC-08 — Blocking:** the owning `pmdMain` and root `staticAnalysis` fail for a
  representative violation, with the new rule identified in the PMD report. No warning
  demotion or blanket suppression is introduced.
- **AC-09 — Compatibility:** targeted unit tests and applicable Java static analysis pass
  on the final edited source. Runtime or deployment certification is not claimed.
- **AC-10 — Governance:** the accepted ADR and current policy documentation reflect
  the new approved amendment, active count, rationale, exceptions, and rollback.
- **AC-11 — Scope audit:** only the intended policy, invariant tests, and related docs
  change. Any required production refactor is a separately scoped, behavior-tested task
  and blocks this narrow policy slice. Preserve existing unrelated working-tree edits.
- **AC-12 — Evidence:** record PASS/FAIL/BLOCKED separately, exact commands, rule count,
  source state, and remaining risks. A failed or unrun gate cannot be called PASS.

## Candidate Disposition

| Candidate | Status in this specification | Reason |
| --- | --- | --- |
| `MutableStaticState` | First blocking candidate, pending baseline | Detects non-private, non-final static fields only; not a concurrency proof |
| `AssignmentToNonFinalStatic` | Reject as duplicate by default | PMD says it is not needed with `MutableStaticState`; require contrary evidence |
| `AvoidDuplicateLiterals` | Report-only candidate | Repeated protocol, JSON, SQL, and annotation strings may be legitimate |
| `GodClass` / `TooManyFields` | Defer | Existing size and complexity rules already cover part of the signal |
| `LawOfDemeter` | Do not activate by default | Fluent APIs and generated DTO access can produce design false positives |
| `ExcessiveParameterList` | Keep current rule and threshold | Exclusive parameter-count owner |
| CPD / new custom AST rules | Out of scope | Requires separate engine or substantial maintenance and gate design |

## Out of Scope

- Adding a Markdown linter or changing documentation formatting policy.
- Adding a second PMD ruleset or a second parameter-count checker.
- Automatically fixing all historical code smells or requiring an unrelated refactor.
- Activating every available PMD design rule.
- Adding CPD, Checkstyle design rules, or clang-tidy in the same change.
- Altering production services, published APIs, migrations, or infrastructure to satisfy
  a heuristic without proving the design improvement.

## Further Notes

- Pre-amendment authority: `config/pmd/simplematch-design.xml` (47 rules at baseline; 48 after the authorized addition),
  `build-logic/src/main/kotlin/com/simplematch/gradle/PmdPolicy.kt`,
  `build-logic/src/test/kotlin/com/simplematch/gradle/PmdPolicyTest.kt`, and
  `build-logic/src/main/kotlin/com/simplematch/gradle/SimpleMatchJavaQualityPlugin.kt`.
- Governance owners: `docs/adr/0001-pmd-quality-policy.md`,
  `docs/reference/pmd-quality-policy.md`, and `AGENTS.md`.
- Existing production code and generated-source boundaries must be read from the actual
  configured Gradle tasks, not inferred from file counts.
- Official rule catalog: https://docs.pmd-code.org/pmd-doc-7.24.0/pmd_rules_java.html
- Official ruleset/Gradle guidance: https://docs.pmd-code.org/pmd-doc-7.24.0/pmd_userdocs_tools_gradle.html
- The original 47-rule freeze remains valid historical context. The owner's explicit
  authorization permits a **new, reviewed amendment**, not unrestricted future changes.
- If no candidate meets the baseline and compatibility gates, publish a no-go decision
  with evidence and leave the canonical ruleset unchanged. This is an acceptable outcome.
