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
| `ci-java.yml` | `manifestCheck`, `staticAnalysis`, build-logic PMD and CI policy, Java tests, Gateway certification, Query Redis security |
| `ci-native.yml` | SHA-verified vcpkg, `ci-fast` build and CTest; **not** full Native Kafka messaging |
| `ci-native-clang-tidy.yml` | Pinned LLVM 21 advisory analysis; warnings are not a blocking style gate |
| `ci-flyway.yml` | Flyway, disposable PostgreSQL, JDBC and bootstrap/migration integration via `verifyPostgres` |
| `ci-cdc.yml` | GitHub checkout SHA identity, manifest validation and real `verifyCdc` |
| `ci-business-kind.yml` | Disposable focused `risk-command` Kubernetes; `status`, `assertions`, `diagnostics` and `cleanup` must all equal `PASS` |
| `ci-local-resource-lifecycle.yml` | Four existing lifecycle shell contracts plus CI tooling unit tests |
| `dependency-submission.yml` | Dependency graph publication; the only workflow with `contents: write` |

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
including against job-level permission overrides.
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
`stage.json` records SHA, attempt, build stage, sample count/continuity and
whether the Kubernetes summary exists. A missing, stale or corrupt sample is
`MISSING` or `INVALID`, never invented. Host measurements are advisory:
they are **not** container memory, image transfer bytes, Kafka durability or
business success. The separate Kubernetes `summary.json` remains a mandatory
all-fields-`PASS` gate, including run-owned cleanup.

After CI changes run:

```text
./gradlew --no-daemon :build-logic:test
python3 -m unittest discover -s tools/ci -p 'test_*.py'
```

The Gradle CI-contract test rejects trigger gaps, lost required tasks,
missing failure artifacts, unpinned actions, overprivileged tokens and missing
Kafka NMT configuration. Python tests exercise sampling and corrupt or
inaccessible host evidence. These are local workflow-contract checks, **not**
GitHub hosted-run or complete Local deployment certifications.

At source `f0b04e123a6f4427a8caa1fa18459cb02157a526` the real hosted
Java and Flyway workflows fail Query security and duplicate-event assertions;
the CDC workflow fails a Market Data recovery test. Those are actual test
failures, not repaired by restructuring CI. Native CI and dependency
submission succeeded on that source. Keep the failing tests blocking until
their owning implementations pass at current source.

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
