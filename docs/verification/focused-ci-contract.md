# Focused GitHub CI: ownership and acceptance

## Scope

GitHub Actions verifies focused changed-code contracts on push and pull
requests; it does not run `verifyAll` or claim complete Local certification.
The authoritative scope decision is
[CI scope](../plans/verification-ci-scope-decision.md). Complete Local
verification remains `./gradlew --no-daemon verifyAll` on clean, committed,
unchanged source under the full-native, disposable-Kubernetes, required
fixture and cleanup prerequisites of
the [runbook](local-production-like-certification.md).

All selected tests and their native failure propagation remain required.
Do not skip broken tests, add `continue-on-error` to mandatory checks, or
replace real integration behavior with a manifest-only assertion.

## Workflow owners

| Workflow | Required proof |
| --- | --- |
| `ci-java.yml` | `manifestCheck`, `staticAnalysis`, Java tests, Gateway certification |
| `ci-native.yml` | SHA-verified vcpkg, `ci-fast` build and CTest; **not** full Native Kafka messaging |
| `ci-native-clang-tidy.yml` | Pinned LLVM 21 advisory analysis; warnings are not a blocking style gate |
| `ci-flyway.yml` | Flyway, disposable PostgreSQL, JDBC and bootstrap/migration integration via `verifyPostgres` |
| `ci-cdc.yml` | Manifest validation and real `verifyCdc` |
| `ci-business-kind.yml` | Disposable focused `risk-command` Kubernetes; Gradle/JUnit owns business assertions, safety and exact run-owned cleanup |
| `ci-local-resource-lifecycle.yml` | Four existing lifecycle shell contracts |
| `dependency-submission.yml` | Dependency graph publication; `contents: write` belongs only to its publication job |

Push/PR source filters deliberately cover `services/**`, `proto/**`, shared configuration,
new PostgreSQL bootstrap/migration code, Compose connectors and Native
`tools/native/**` inputs. Native binary and source-download cache keys
include `vcpkg-configuration.json` so registry configuration changes invalidate
the corresponding cache entries. Broader service triggers may run some extra checks
for service documentation changes; this is preferable to silently omitting a
required test. Direct pushes to `master` or `main` also run lifecycle checks.

Java, Flyway and CDC upload JUnit evidence even after failure. The clang-tidy
advisory also attempts to upload its redacted report on failure; when the analyzer
fails before a report exists, its job remains failed rather than inventing evidence.
External actions use commit SHA pins, and standard verification tokens are read-only,
including against job-level permission overrides. Dependency submission has a
read-only workflow token and grants `contents: write` only to the job running
the pinned Gradle dependency-publication action.
The workflows rely on native GitHub checkout and its run/commit metadata.
They do not compare the checkout SHA again or publish a build-input receipt.
Dependency pins and business artifact/session identities remain required.
No CDC step requires an event-history whitespace range. Developers use `git diff --cached --check` for staged changes
(also enforced by the installed existing pre-commit hook) and `git diff --check`
for unstaged changes.

## Hosted capacity and verification boundaries

The runner's standard Docker, disk, memory and load commands emit advisory
diagnostics in an `if: always()` step after the focused run.
The post-run output is visible in the job log and uploaded as a plain text
artifact labeled with GitHub's source SHA, run ID and attempt. Commands that
cannot run on a failed Docker host report their native errors; no sampler,
CSV continuity parser or secondary JSON success verdict is maintained.
The post-run native commands have bounded timeouts, and the filesystem
containing Docker RootDir is measured separately from the workspace.
These host snapshots are **not** time-correlated container memory peaks,
image transfer bytes, Kafka durability, or business success. The 2026-12-09
owner decision retires separate mandatory cgroup/RSS/OOM observations and
custom infrastructure identity checks. Business fault and durability
assertions remain. The actual Gradle `verifyKubernetes` exit status and cleanup
remain the required Hosted gate; the advisory diagnostics never override it.

## Verification authority

The GitHub workflow files and actual hosted job outcomes are the authorities
for effective triggers, permissions, selected tests and completion. Local
Gradle plugin application and real project tasks verify build conventions;
the lifecycle shell contracts exercise resource ownership; neither these
tests nor a local YAML check can prove remote Hosted dispatch.
Keep assertions and cleanup in the owning domain/integration tests, without
a second workflow-verdict parser.

This document describes the currently configured scope, not evidence that
every hosted workflow has passed at a particular source revision. A passing
focused job never supersedes a complete-Local `verifyAll` result.
The CI redesign history and source-scoped audits are preserved in the
[archived policy decision](../plans/archive/verification-ci-scope-decision-legacy.md).
