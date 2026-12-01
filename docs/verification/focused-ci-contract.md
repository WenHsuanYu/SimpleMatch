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

## CI-T03 regression test lifecycle (#291)

The AC-first audit used the 15 `@Test` methods actually present in
`GithubCiWorkflowContractTest.kt` at integration base
`e28f78b5b4fbe8aebe0cfe585a767ac701c38e53`. The earlier #291 preflight
count of 14 is stale. All 15 requirements survive; implementation-coupled
assertions are replaced where they provided no additional coverage. The tests
read actual job/action structure with the existing repository SnakeYAML parser;
they do not replace GitHub's own workflow/expression validation.

| Original test contract | CI-T03 decision | Independent evidence or coverage limits |
| --- | --- | --- |
| Service push/PR inputs | Replace indentation scanner with resolved event/path mapping | Actual push and PR scheduling remains Hosted evidence; synthetic missing-path fixture rejects a regression |
| Lifecycle direct pushes | Replace with YAML event mapping | Lifecycle shell contracts remain the executed behavior |
| Lifecycle Java setup ordering | Replace display-name offsets with step order and composite Java 25 input | Four shell suites actually run via `installDist`/Gradle in Hosted lifecycle job |
| Disable unused Paketo cloud bindings | Retain the task configuration assertion | Docker image building exercises availability; no separate environment-property runtime verifier exists |
| Paketo builder identity | Replace duplicated fixed digest with a valid registry SHA-256 reference check and rotation/invalid-tag fixtures | #295 owns provenance and actual source-bound image receipt; a digest-shaped value alone does not prove provenance |
| Required Gradle/Native verification and fail propagation | Replace document-wide substrings with bounded command recognition in enabled jobs/steps; retain explicit Flyway selection until #293 | Gradle task executions, Native CTest and disposable `risk-command` verdict remain independent; disabled jobs and echo/comment/`|| true` fixtures cannot satisfy `verifyPostgres` |
| Failure JUnit evidence | Verify a failure-upload step follows actual verification in its owning job | Actual GitHub artifact upload is Hosted evidence; success-only, wrong-job and before-verification fixtures fail |
| Kafka NMT configuration | Replace YAML text match with parsed workflow/job environment | `CdcEnvironmentKafkaOptionsTest` covers broker/Connect configuration; NMT flag is not evidence of measured memory |
| CI contract/Python/host tools selected | Replace source-wide checks with executable commands | `:build-logic:test`, `tools/ci` unit tests and capacity-stage evidence remain independent |
| External Action pins and workflow authority | Retire fixed workflow count; inspect every `.yml`/`.yaml` workflow and nested composite; enforce SHA/least privilege | #292 owns upstream release provenance/Dependabot; synthetic nested mutable ref fails, SHA rotation passes |
| Job write escalation | Retain negative fixture with semantic permissions evaluation | GitHub's effective token remains the Hosted authority |
| Dependency publication escalation | Move the write exception to the publication job; root and unrelated jobs remain read-only | Dependency graph publication remains observable in its Hosted workflow; inheritance and job-override fixtures guard privilege boundaries |
| Native cache invalidation | Replace exact two-key count with binary/download cache purpose and registry-config `hashFiles` input | Hosted vcpkg cache observations remain independent; #294 owns tool reuse changes |
| Native builder/tool triggers | Retain parsed push/PR shared-input mapping | Hosted scheduling for builder/extraction changes remains independent |
| Advisory analyzer failure artifact | Replace display-name indentation with same-step conditional upload and expected report path | The Native analyzer's exit status, report generation and Hosted artifact remain independent |

The additional regression fixtures accept equivalent inline YAML maps and
lists, legitimate Action/Paketo SHA rotations, and `.yaml` composite actions;
they reject mutable nested refs, missing selected verification, elevated
permissions, missing tracked inputs, success-only JUnit upload and an invalid
cleanup verdict. A required verification step gated by `if: false` no longer
satisfies task selection. No domain tests or PMD/Native policies were retired.

The local TDD proof first changed only two fixtures: equivalent inline
`permissions` and `paths` failed against the old indentation scanner
(17 tests, 2 failures). A parser using SnakeYAML's safe constructor, duplicate
key rejection and GitHub Actions `on` normalization passed both. The later
non-false `continue-on-error` fixture also exposed a failure-propagation gap;
the current contract rejects true literals and dynamic values. The digest
literal and fixed workflow count had no independent safety value; shape checks
and the relevant runtime evidence supersede them. Further RED fixtures
confirmed that a skipped required Gradle step and legitimate `.yaml` extension
or explicit `${{ always() }}` conditions needed distinct handling; all pass
after the semantic checks were updated.

At test-source SHA-256
`8de4219969015f4393259ed62249e63b73bec0d9a63cd4c7c5d5fc221f686ace`,
the focused CI contract passed **27/27**, the complete `:build-logic:test`
passed **38/38**, `:tools:kubernetes-tests:manifestTest` passed **19/19**,
`tools/ci` unittest discovery passed **17/17**, and four local lifecycle
shell contracts completed successfully. Gradle tests were ultimately run
sequentially after two overlapping invocations collided in their shared
`in-progress-results-generic.bin` output; the separate reruns passed. A
catalog/BOM-managed test-only SnakeYAML dependency was added to build-logic
via the affected lock update, leaving existing Antlr locks intact. These
results establish local policy/config regression coverage only; GitHub
workflow acceptance and the pending predecessor #290 Hosted criterion require
fresh Hosted evidence. No change to the `verifyAll` scope or Flyway task
selection is claimed. Those counts and the test-source hash describe the
initial candidate, before independent review corrections.

The follow-up #291 review identified false passes when a required verification
job was disabled, when shell text merely mentioned a task, when failure uploads
belonged to a different job or appeared too early, when path exclusions cancelled
a required trigger, when cleanup conditions used `or`, or when additional jobs
inherited dependency-publication authority. Corrections use the parsed jobs and
effective permissions, keep limited direct Gradle/timeout command recognition,
and require all four selected-run `PASS` comparisons joined by `and`.
Negative fixtures also cover all four lifecycle scripts, the owning Kafka job's
effective NMT environment (including verification-step overrides), and
explicitly restrictive empty job permissions. The checks accept each lifecycle
fixture in a distinct enabled step after Java setup; disabling the cleanup
verdict step is rejected even when its shell body remains in the file.
The direct Gradle contract does not interpret values of `--tests` and other
known task-external options as executable tasks, and a disabled dependency
publication job/action cannot satisfy writer ownership. Review lesson: keeping
job, step and option context prevents false passes without reproducing the
whole GitHub Actions or Shell interpreter.
Fresh review regressions also reject Gradle `--dry-run`/`-m`, excluded required
tasks (`-x` or `--exclude-task`), a masked cleanup `jq` exit, and negative
source-path patterns that cancel required coverage. Native CMake/CTest must
start as actual shell commands, and disposable Kubernetes options must belong
to the same runnable `verifyKubernetes` invocation. Lifecycle fixtures after
an unconditional early exit and jobs with an unsupported `needs` dependency
cannot satisfy required execution; review a new job DAG explicitly before
extending this narrow contract.
Required CTest also rejects list-only `-N`/`--show-only` modes, and required
CMake builds reject no-op `help`/`clean` targets. Shell `&&` sequences cannot
supply Gradle flags through a later echo, and cleanup `jq` after an unconditional
exit cannot establish the selected-run verdict.
These are local contract tests of the currently used YAML subset. GitHub's
expression evaluator, workflow scheduling, and real upload/publication outcomes
still require Hosted verification; no claim of general shell or glob parsing is
made. See the current source's focused test results and independent review for
the corrected candidate rather than reusing the original candidate's 27/27.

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
