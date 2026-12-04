# Java Error Prone patch safety and OpenRewrite adoption assessment

Status: optional patch workflow; Apache recipe discovery is available, while the
MSAL 2.77.0 runtime remains unverified. This is not an automated remediation gate.

## Existing Error Prone policy and evidence

All repository-owned Java compile tasks use Java 25, `net.ltgt.errorprone` 5.1.0, and
Error Prone 2.50.0 through `SimpleMatchJavaConventionsPlugin`. Enabled built-in checks
retain their upstream `ERROR` or `WARNING` severity; disabled/experimental checks are
not silently activated. The existing three explicit `ERROR` overrides are
`MissingOverride`, `EqualsGetClass`, and `FutureReturnValueIgnored`. In particular,
`allErrorsAsWarnings = false` does not promote every warning to an error.

`disableWarningsInGeneratedCode = true`, the repository-root-anchored excluded-paths
regex, and the dedicated generated compilation task exclude third-party and generated
sources from Error Prone analysis while retaining classes as compilation dependencies.
Protobuf and gRPC generated Java must not be patch targets.

Compile the actual project Java sources and run blocking `staticAnalysis`
when checking the current Error Prone policy. Compiler warnings from Lombok
or other processors do not independently establish an Error Prone diagnostic.

The build-logic TestKit suite is not an ongoing verification entry point.
Actual compilation and blocking `staticAnalysis` tasks enforce Error Prone;
the optional patch interface must be evaluated independently before use.

## Safe auto-patch protocol

Do not turn on `-XepPatchLocation:IN_PLACE` in the shared Gradle convention, CI,
`staticAnalysis`, `check` or `verifyAll`. An Error Prone patch is a *proposed edit*,
not a proof of behavioral equivalence. Its upstream patch interface is experimental.

When an actual enabled check yields a fix, run a **single compilation task** against
an isolated, run-owned source copy, with the source-root patch location rather than
`IN_PLACE`. Start with `MissingOverride` or another specifically approved,
syntax-preserving check. Inspect the generated `error-prone.patch`, every path and
hunk, and the original source hashes. Never overwrite concurrent WIP. Independently
review semantics, especially for the API/domain and asynchronous call boundaries;
run affected compilation and behavioral tests before accepting any patch. Confirm
that generated, vendored and external Java are absent from its file list.

`DefaultCharset` is **not** suitable for indiscriminate patching here: text/binary
encoding can be part of wire, log, CDC or persisted representation contracts.
Likewise, do not auto-patch `FutureReturnValueIgnored` where a future's completion,
ACK order, error propagation or cancellation carries protocol meaning; do not
rewrite `EqualsGetClass` without examining inheritance and equality contracts.
Avoid `-XepAllDisabledChecksAsWarnings` as an automatic baseline expansion.

There are currently no enabled Error Prone source diagnostics requiring an automatic
fix. Thus a batch source patch would introduce risk without resolving a verified
Error Prone failure. Do not change severity or suppress findings to obtain a pass.

## OpenRewrite opportunity and limitations

OpenRewrite is a recipe-based refactoring engine, not another static-analysis
diagnostic engine. It does **not** read every PMD/Checkstyle/SpotBugs report and
automatically fix every corresponding warning. Recipes must be deliberately
activated, and their output must be type-attributed and compiled in context.

A point-in-time XML report inventory in the dirty checkout contains **5,764 PMD
violations across 40 XML report files** (39 configured-module reports and one
zero-finding report from a retired module), with a mixture of generation timestamps:
`UseExplicitTypes` 1,340, `MethodArgumentCouldBeFinal` 1,127,
`UnitTestAssertionsShouldIncludeMessage` 1,078, and `LocalVariableCouldBeFinal`
179. These are **not** a fresh same-run acceptance baseline. Count newly reported
violations only after validating report freshness and full source scope.

Recipes with clear, verifiable first-pass value include
`org.openrewrite.java.ShortenFullyQualifiedTypeReferences` (import conflict-aware)
and `org.openrewrite.java.RemoveUnusedImports`; selective `OrderImports` may also
help, but must respect the repository's customized Google Checkstyle import order.
`org.openrewrite.staticanalysis.MissingOverrideAnnotation` overlaps Error Prone,
but has little immediate value because the compiled tree currently has no finding.
The maintainer now permits MSAL internal-use recipes without paid subscription,
provided precompiled distribution access is not assumed.
Some high-volume PMD rules have no verified one-to-one OpenRewrite recipe.
In particular, `UseExplicitTypes` requires judgment about Java 25 `var` usage,
and assertion messages require test-intent-specific language. `FinalizeMethodArguments`
exists but its current catalog marks it **Moderne Source Available License** rather
than unrestricted Apache-2.0; precompiled source-available and proprietary recipes
require a Moderne subscription, so confirm access/terms before treating them as
available. Apache-2.0 recipes still require repository authentication.
Do not mass-enable broad composite `CodeCleanup` or `CommonStaticAnalysis` recipes.

The official OpenRewrite Gradle plugin is pinned at **7.44.1**. Recent releases
are resolved from the authenticated Code Genome Project Maven repository.
Credentials belong in the operator's private Gradle configuration, never in
the repository or CI logs. On 2026-12-04, the scoped
`:tools:postgresql-bootstrap:rewriteDiscover` completed successfully with
Gradle 9.7/Java 25 and confirmed 431 available recipes, including the custom
Apache-only `com.simplematch.rewrite.Imports` composition. Discovery is a plugin
resolution/configuration smoke test, **not** a source-parser or recipe-run test.

The newly configured pilot loads the plugin for **one Java subproject** only
when `-PrewritePreview=true` is given, using the optional Kotlin script
`gradle/openrewrite-preview.gradle.kts` invoked from that module's
`build.gradle.kts`, not at root or during normal CI. It uses two Apache-2.0 import
recipes and **no commercial recipe dependencies** or recipe BOM. The plugin
enables `failOnInvalidActiveRecipes`, `throwOnParseFailures` and
`logCompilationWarningsAndErrors`, disables experimental Gradle build-script
parsing, and excludes generated/vendor paths. These exclusions are not a
source-ownership guarantee. The complete parser input inventory and
compatibility with the module's source layout remain unverified pending a
sanitized isolated-copy `rewriteDryRun`.
Inspect `build/reports/rewrite/rewrite.patch`, type-attribution/parse errors,
affected source hashes, and whether changes touch existing WIP. `rewriteDryRun`
writes reports but does not modify source; `rewriteRun` writes source and must
**not** be attached to `check`, `staticAnalysis`, CI or `verifyAll`.

Acceptance for any candidate recipe: the preview touches only authorized owned
Java; its source diff is necessary and coherent; semantic contracts, source
selection and reproducible builds are unchanged; focused compilation/tests and
static analysis show a measurable reduction of the targeted rule; second dry run
on an isolated copy of the **accepted result** is idempotent; Standards and Spec
reviews find no blocker. Begin with import-only
rewrites, not Kafka ACK, CDC replay, PostgreSQL transactions, QuickFIX mapping,
concurrency, security, nullability or resource-lifetime changes.

## Decision

The opt-in workflow is configured in
`tools/postgresql-bootstrap/build.gradle.kts`,
`gradle/openrewrite-preview.gradle.kts` and `config/openrewrite/recipes.yml`;
see [execution and safety](../development/openrewrite-preview.md).
Apache-2.0 and MSAL internal-use recipes may be used under their respective
licenses without an assumption of commercial licensing, but an accessible
binary, complete dependency resolution and a successful target-project dry run
remain prerequisites. MSAL 2.77.0 has no verified runnable JAR in this
repository and MSAL `rewriteDryRun` must not be reported as passed.
Treat every generated patch as untrusted until reviewed and tested.
Neither tool replaces blocking Java quality gates or Local `verifyAll`.
Historical pilot commands, dependency download failures and their specific
source revision are in the [archived evaluation](archive/java-errorprone-openrewrite-evaluation-record.md).

Official references:
- [Error Prone patch interface](https://errorprone.info/docs/patching)
- [Error Prone compiler flags](https://errorprone.info/docs/flags)
- [OpenRewrite Gradle plugin reference](https://openrewrite.github.io/rewrite-gradle-plugin/)
- [OpenRewrite Gradle `rewriteDryRun`](https://docs.openrewrite.org/reference/gradle-plugin-configuration)
- [OpenRewrite FQN shortening recipe](https://docs.openrewrite.org/recipes/java/shortenfullyqualifiedtypereferences)
- [OpenRewrite method arguments recipe license](https://docs.openrewrite.org/recipes/staticanalysis/finalizemethodarguments)
