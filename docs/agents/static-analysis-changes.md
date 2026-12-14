# Static-Analysis Changes

Use this policy when resolving analyzer findings, changing Checkstyle, PMD or
clang-tidy rules, settings, scope or severity, creating custom lint rules, or
adding suppressions. Consult the [PMD quality policy](../reference/pmd-quality-policy.md)
and [Native static analysis](../reference/native-static-analysis.md) for the
applicable analyzer contracts.

## Rule changes

Checkstyle, PMD and clang-tidy rules are not frozen. Obtain explicit
authorization from the responsible human developer **for each proposed rule,
setting, scope or severity change before editing**. Record approval, rationale,
and positive and negative validation in the owning Issue or ADR.

Preserve required gates and coverage. Never change a rule merely to make a
failing build pass.

## Custom rules

For confirmed, mechanically detectable anti-patterns and deprecated APIs,
propose project-wide custom linter rules with explicit authorization. Reuse
existing checks when sufficient; otherwise select Checkstyle, PMD, clang-tidy,
or ast-grep as appropriate. Verify both rejected and permitted examples, scan
applicable handwritten sources, and document detection coverage limits.

Wire blocking CI checks through existing CI analyzers. Keep ast-grep an
explicit local-only check, outside CI `staticAnalysis` and `verifyAll`.
Use behavioral tests for semantic invariants that static analysis cannot
reliably establish.

## Finding disposition and suppression

Resolve findings in source when feasible and verify the change with tests.
Use `@SuppressWarnings` only when no viable source fix exists and the user
explicitly approves it. Scope the annotation to the affected code and record
the reason locally.
