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
| `ci-cdc.yml` | GitHub event-range diff hygiene, manifest validation and real `verifyCdc` |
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
The CDC workflow checks the GitHub push's entire before-to-after range or
the PR base-to-merge range. Missing or divergent Git history fails closed;
manual dispatch checks only the most recent commit because it has no
recorded push-before endpoint.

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
Kafka NMT configuration. Python tests exercise sampling, corrupt or inaccessible
host evidence, multi-commit push ranges, real synthetic PR merge checkouts, and
unrelated/missing Git ancestry. These are local workflow-contract checks, **not**
GitHub hosted-run or complete Local deployment certifications.

At source `f0b04e123a6f4427a8caa1fa18459cb02157a526` the real hosted
Java and Flyway workflows fail Query security and duplicate-event assertions;
the CDC workflow fails a Market Data recovery test. Those are actual test
failures, not repaired by restructuring CI. Native CI and dependency
submission succeeded on that source. Keep the failing tests blocking until
their owning implementations pass at current source.

## Retrospective

Flyway formerly missed the new PostgreSQL integration owners and declared
Docker/Compose inputs. CDC previously ran `git diff --check HEAD^1 HEAD`,
which covered only the last commit of a multi-commit push. The Kubernetes
workflow formerly embedded nontrivial awk/jq host-evidence policy in YAML.
Deterministic CI-contract tests, a full event-range selector, and a
testable standard-library host-evidence module now address those recurrence
risks without weakening the Local verifier or moving business logic into YAML.
Independent Standards and Spec reviewers reported no P0/P1 in the initial
rebuild. Their nonblocking recommendations prompted additional source-filter,
cache-key, token-override, source-history and advisory-evidence regression
coverage. Local test PASS does not supersede hosted CI or full Local acceptance.
