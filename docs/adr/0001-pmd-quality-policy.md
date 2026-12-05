# ADR 0001: Java PMD quality policy

Status: accepted. The executable source of truth is
[`config/pmd/simplematch-design.xml`](../../config/pmd/simplematch-design.xml),
with operating rules in the [PMD reference](../reference/pmd-quality-policy.md).

## Decision

Apply pinned PMD 7.24.0 to all project-owned handwritten Java in configured
main, test, and test-fixtures source sets. Exclude generated and third-party
code by source ownership, not by broad package-name exemptions. Run the
blocking `staticAnalysis` Gradle lifecycle and per-module quality gates.

Import all seven Java category rulesets: `errorprone`, `bestpractices`,
`multithreading`, `performance`, `security`, `codestyle`, and `design`.
The canonical XML explicitly excludes `CommentDefaultAccessModifier`,
`UseExplicitTypes`, `LocalVariableCouldBeFinal`, and
`MethodArgumentCouldBeFinal` from `codestyle`, and `LawOfDemeter`,
`InvalidJavaBean`, and `LoosePackageCoupling` from `design`.
Do not assume an enumerated rule count: category contents are version-dependent.
The Gradle minimum priority is 2, with priority 1–2 findings blocking.

PMD's `ExcessiveParameterList`, `MutableStaticState`, and
`AssignmentToNonFinalStatic` have default priority 3 in PMD 7.24.0 and
are not evaluated at the approved priority-2 threshold. Parameter safety
and mutable-state ownership remain design-review concerns. Do not add a
parallel parameter-count gate or elevate individual rules without separate
maintainer approval. Checkstyle, SpotBugs, and Error Prone remain separate
blocking checks for handwritten Java. Checkstyle
`UnnecessaryFullyQualifiedType` and PMD `UnnecessaryFullyQualifiedName`
are in force; the optional custom Java-FQN source-lint is not a gate.

## Governance and verification

Static analysis supports overall code health, defect prevention, and
maintainability; warning elimination alone is not a design objective.
Any PMD rule, priority, threshold, exclusion, or suppression change requires
explicit human maintainer authorization, source-backed rationale, affected
source inventory, and a rollback condition. Prefer a behavior-preserving
source correction over exclusions. Allow only narrowly scoped, documented
exceptions; no broad baseline, `ignoreFailures`, or skipped mandatory task.

The authoritative verification is the actual `staticAnalysis` task and its
Checkstyle, PMD, SpotBugs, and Java compilation results on the current
source revision. Gradle build-logic TestKit unit fixtures are not maintained
as an additional policy test suite. Plugin application, task wiring, and
actual Java owners must still build and execute their required analysis.

Changing an analyzer's configuration is not proof that the resulting
quality gate or full Local `verifyAll` passed. Keep all unresolved runtime
and certification obligations in their respective owning specifications.
The [archived rollout record](archive/0001-pmd-quality-policy-rollout-record.md)
preserves amendment chronology but is not an active policy source.
