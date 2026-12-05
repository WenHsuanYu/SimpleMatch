# Focused GitHub CI: ownership and acceptance

## Scope

GitHub Actions verifies focused changed-code contracts on push and pull
requests; it does not run `verifyAll` or claim complete Local certification.
The authoritative scope decision is
[CI scope](../plans/verification-ci-scope-decision.md). Complete Local
verification remains `./gradlew --no-daemon verifyAll` on the current worktree
(WIP is allowed), under the full-native, disposable-Kubernetes, source
identity, evidence and cleanup prerequisites of
the [runbook](local-production-like-certification.md).

All selected tests and their native failure propagation remain required.
Do not skip broken tests, add `continue-on-error` to mandatory checks, or
replace real integration behavior with a manifest-only assertion.

## Workflow owners

| Workflow | Required proof |
| --- | --- |
| `ci-java.yml` | `manifestCheck`, `staticAnalysis`, Java tests, Gateway certification, Query Redis security |
| `ci-native.yml` | SHA-verified vcpkg, `ci-fast` build and CTest; **not** full Native Kafka messaging |
| `ci-native-clang-tidy.yml` | Pinned LLVM 21 advisory analysis; warnings are not a blocking style gate |
| `ci-flyway.yml` | Flyway, disposable PostgreSQL, JDBC and bootstrap/migration integration via `verifyPostgres` |
| `ci-cdc.yml` | GitHub checkout SHA identity, manifest validation and real `verifyCdc` |
| `ci-business-kind.yml` | Disposable focused `risk-command` Kubernetes; Gradle/JUnit owns business assertions, safety and exact run-owned cleanup |
| `ci-local-resource-lifecycle.yml` | Four existing lifecycle shell contracts plus CI tooling unit tests |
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
The CDC workflow uses a shallow checkout (`fetch-depth: 1`) and compares
`git rev-parse --verify HEAD` with the GitHub event's `GITHUB_SHA`. On PRs,
this identifies the checked-out synthetic merge commit; on push or manual
dispatch, it identifies the selected event commit. An identity mismatch fails
the job. CDC evidence independently records `HEAD`, source-input digests,
runtime image identities and cleanup. No CDC step requires an event-history
whitespace range. Developers use `git diff --cached --check` for staged changes
(also enforced by the installed existing pre-commit hook) and `git diff --check`
for unstaged changes.

## Hosted capacity and verification boundaries

`tools/ci/host_capacity.py` collects 15-second Linux host samples for CPU
jiffies, MemAvailable, workspace/Docker free bytes and network counters.
`stage.json` records SHA, attempt, build stage, and sample count/continuity.
A missing, stale or corrupt sample is `MISSING` or `INVALID`, never invented.
Host measurements are advisory: they are **not** container memory, image
transfer bytes, Kafka durability, or business success. The Kubernetes JUnit
test task is the required Hosted gate, including run-owned cleanup: a failed
assertion or cleanup fails Gradle and therefore the CI job without an additional
JSON verdict parser.

After CI changes run:

```text
python3 -m unittest discover -s tools/ci -p 'test_*.py'
```

## Verification authority

The GitHub workflow files and actual hosted job outcomes are the authorities
for effective triggers, permissions, selected tests and completion. Local
Gradle plugin application and real project tasks verify build conventions;
`tools/ci` Python tests exercise CI tooling logic;
they do not parse arbitrary GitHub Actions YAML or prove remote dispatch.
Keep assertions and cleanup in the owning domain/integration tests, without
a second workflow-verdict parser.

This document describes the currently configured scope, not evidence that
every hosted workflow has passed at a particular source revision. A passing
focused job never supersedes a complete-Local `verifyAll` result.
The CI redesign history and source-scoped audits are preserved in the
[archived policy decision](../plans/archive/verification-ci-scope-decision-legacy.md).
