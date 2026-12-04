# Focused GitHub CI: ownership and acceptance

## Scope

GitHub Actions verifies focused changed-code contracts on push and pull
requests; it does not run `verifyAll` or claim complete Local certification.
The authoritative scope decision is
[CI scope](../plans/verification-ci-scope-decision.md). Complete Local
acceptance remains `./gradlew --no-daemon verifyAll` under the clean-source,
full-native, disposable-Kubernetes, evidence and cleanup prerequisites of
the [runbook](local-production-like-certification.md).

The rebuild retains all selected tests and independent failure verdicts.
Do not skip broken tests, add `continue-on-error` to mandatory checks, or
replace real integration behavior with a manifest-only assertion.

## Workflow owners

| Workflow | Required proof |
| --- | --- |
| `ci-java.yml` | `manifestCheck`, `staticAnalysis`, build-logic unit tests (including PMD policy), Java tests, Gateway certification, Query Redis security |
| `ci-native.yml` | SHA-verified vcpkg, `ci-fast` build and CTest; **not** full Native Kafka messaging |
| `ci-native-clang-tidy.yml` | Pinned LLVM 21 advisory analysis; warnings are not a blocking style gate |
| `ci-flyway.yml` | Flyway, disposable PostgreSQL, JDBC and bootstrap/migration integration via `verifyPostgres` |
| `ci-cdc.yml` | GitHub checkout SHA identity, manifest validation and real `verifyCdc` |
| `ci-business-kind.yml` | Disposable focused `risk-command` Kubernetes; `status`, `assertions`, `diagnostics` and `cleanup` must all equal `PASS` |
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
./gradlew --no-daemon :build-logic:test
python3 -m unittest discover -s tools/ci -p 'test_*.py'
```

The dedicated `GithubCiWorkflowContractTest.kt` structural suite was retired
at the developer's request: no broad in-repo suite now attempts to interpret
GitHub Actions YAML, its shell steps, workflow permissions and triggers as an
executable CI contract. GitHub-hosted runs remain the authority for actual
job selection and task outcomes. The independent `tools/ci` Python tests still
exercise sampling and corrupt or inaccessible host evidence; build-logic PMD
and other unit tests remain selected.

## CI workflow test retirement (2026-12-03)

The former `GithubCiWorkflowContractTest.kt` interpreted GitHub Actions YAML,
shell commands, permissions and triggers with a bespoke test parser. It was
removed entirely, along with its one CI invocation and unused test dependency,
because it duplicated hosted validation at high maintenance cost. CI still
executes the actual manifest, Java quality, PMD, integration and certification
tasks; infrastructure behavior is verified by the owning integration suites.
Historical assertions and their previous test outcomes remain in Git history.

## Retrospective

Flyway formerly missed the new PostgreSQL integration owners and declared
Docker/Compose inputs. The earlier CDC `git diff --check HEAD^1 HEAD`
covered only the last commit of a multi-commit push. A later event-range
checker required full Git history and failed when the event's before commit
was unavailable; #290 retired that style prerequisite, its exclusive Python
tests and its Gradle assertion. The native local staged check belongs to the
existing Git hook; the CI checkout still verifies GitHub source identity.
The Kubernetes workflow formerly embedded nontrivial awk/jq host-evidence
policy in YAML; its testable host-evidence module remains.
Independent Standards and Spec reviewers reported no P0/P1 in the initial
rebuild. Their nonblocking recommendations prompted additional source-filter,
cache-key, token-override, source-history and advisory-evidence regression
coverage. Local test PASS does not supersede hosted CI or full Local acceptance.
