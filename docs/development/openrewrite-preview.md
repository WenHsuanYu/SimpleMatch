# OpenRewrite: Apache-2.0 and MSAL PMD previews

The OpenRewrite pilot uses an **opt-in Gradle Kotlin script plugin** at
`gradle/openrewrite-preview.gradle.kts`, applied by
`tools/postgresql-bootstrap/build.gradle.kts` only when
`-PrewritePreview=true` is explicitly supplied. It covers only that Java
module and is not applied at the root, `check`, `check -x test` or CI. The normal build does not resolve the authenticated OpenRewrite
plugin or need Code Genome credentials. Do not use the former init script.

## License and credentials

The Gradle plugin is pinned to `7.44.1`. The default `imports` profile activates
only the Apache-2.0 core recipes `ShortenFullyQualifiedTypeReferences` and
`RemoveUnusedImports`. The `apache-bootstrap-literal` profile applies a narrowly
scoped, Apache-2.0 text Recipe for the PMD numeric-literal violation. Both are
defined in `config/openrewrite/recipes.yml`.

The optional `msal-method-arguments` and `msal-local-variables` profiles use
`org.openrewrite.recipe:rewrite-static-analysis:2.77.0` with `FinalizeMethodArguments` and
`FinalizeLocalVariables`, respectively. **MSAL permits internal use on one's
own code without purchasing a commercial subscription**, subject to its
restrictions on externally offering or distributing the functionality. Its
precompiled artifacts are available to Moderne customers; a free Code Genome
download token alone does not grant access. These profiles require an explicit
`-PrewriteMsalOwnCodeApproved=true` acknowledgement and remain unverified until
the pinned module can be built and loaded lawfully. Do not enable them by default.
The `io.moderne:jsonrpc` artifact is a runtime dependency of OpenRewrite core,
not a commercial recipe or subscription requirement.

The Code Genome Project Maven repository still requires a free download account
and token to retrieve the plugin and its Apache-licensed dependencies. Store the
following properties only in the operator's `~/.gradle/gradle.properties`, or
inject equivalent Gradle project properties from a private credential manager:

```properties
codegenomeUsername=your-account
codegenomePassword=your-download-token
```

Never put token values in repository files, terminal command arguments, chat,
CI logs or screenshots. The opt-in script's `buildscript` block loads the
plugin and its content-filtered Code Genome repository; its project repository
also resolves only `org.openrewrite` and `io.moderne:jsonrpc` from Code Genome.
Maven Central is retained for third-party dependencies. Only the optional
`rewrite` configuration is exempt from dependency locking; production
configurations remain locked, although detached Rewrite runtime dependencies
are not guaranteed to be locked.

## Run and inspect

From the project root, discover the available recipes without editing sources:

```sh
./gradlew -PrewritePreview=true :tools:postgresql-bootstrap:rewriteDiscover --console=plain
```

Recipe discovery does not prove safe source coverage or successful recipe execution.
The pinned MSAL artifact and recipe compatibility remain unverified. Use only an
accessible, lawfully obtained exact version; if building the official
[v2.77.0 source](https://github.com/openrewrite/rewrite-static-analysis/tree/v2.77.0),
use an isolated environment and private run-owned Maven repository. Verify actual
publication identity, dependencies and license notices. Do not substitute
`latest.release`, relabel snapshot artifacts or downgrade dependencies to bypass
resolution failures.

Before running a source preview, create a sanitized disposable project copy,
containing the selected Java module and its required project dependencies but
not credentials, unowned files or concurrent changes. Run the following there:

```sh
./gradlew -PrewritePreview=true -PrewriteIsolatedCopyApproved=true \
  :tools:postgresql-bootstrap:rewriteDryRun --console=plain
```

The preview script rejects other tasks (including `rewriteRun`), multiple
tasks, skipped tasks, dependency lock/verification-metadata writes and
system-property recipe/style overrides. The isolated-copy flag is an
explicit operator acknowledgement, not a technical proof of safe input roots.
The generated candidate patch is at
`tools/postgresql-bootstrap/build/reports/rewrite/rewrite.patch`. Dry run does
not modify source files; `rewriteRun` **does**, and must never be run on the
shared dirty worktree. Source exclusions are defensive filters only, not proof
that the parser reads exclusively owned handwritten Java files. Inspect the
actual input inventory and every patch hunk; reject generated, vendored,
external, hidden/private or concurrently edited inputs. Prefer no change over
an unreviewed edit to Java type binding, annotation semantics or public API.

For each accepted change, run the affected module's compile, check and relevant
behavioral tests, inspect changes to the intended lint findings, and repeat
dry run on an isolated copy of the accepted result to test idempotence. Retire
existing regression tests only after proving equivalent retained coverage.
Use independent Standards and Spec reviews; a scoped pass is not complete Local acceptance.

Official references: [Gradle plugin reference](https://openrewrite.github.io/rewrite-gradle-plugin/),
[configuration](https://docs.openrewrite.org/reference/gradle-plugin-configuration),
[licensing](https://docs.openrewrite.org/licensing/openrewrite-licensing).
