> **Archive only.** This source-scoped transition record is retained for historical context. It is not an executable current runbook, architecture or acceptance authority. Follow the corresponding active document and source-selected tests instead.

# Verification CI scope decision

Owner decision: 2026-10-29, after S0 and before S1.
This decision supersedes the mandatory complete-CI portions of [specification #196](https://github.com/WenHsuanYu/SimpleMatch/issues/196).
Complete local automation remains required.
Local-only applicability (2026-12-01): the 15-owner/41.742 GiB request
figures below are the original S0 evaluation, not a capacity requirement
for the accepted five-owner/400-book Local topology. This decision still
separates focused hosted CI from complete Local verification; it does not
require Staging/Production deployment or a hosted full `verifyAll`.

## Historical S0 CI job-staging assessment

In this section *staging* means splitting/sequencing CI jobs, **not** the
SimpleMatch Staging deployment environment. The older 15-owner request figures
are retained as the dated hosted-runner trade-off, not a current Local gate.
The [S0 resource assessment](shell-test-reduction-s0/resources.md) records a 41.7421875 GiB full-profile request envelope.
Compose and Kubernetes already execute in separate stages.
Splitting their jobs therefore cannot remove that Kubernetes request envelope.
Fifteen concurrent Matching main containers alone request 30 GiB.
Required fleet and isolation scenarios need the complete fixed fleet during their observations.
Splitting those owners into independent jobs would not prove the same scenario.

Focused service and dependency scenarios can run separately.
That reduces CI scope and concurrent demand, while complete local verification retains the full requirement set.
The current source provides no requirement-preserving staging plan that fits every complete scenario on a standard hosted runner.
This is a declared-capacity assessment. It does not measure actual RSS or predict an exact runtime failure.

## Adopted scope

Use focused business verification for push-triggered CI.
Prioritize authenticated HTTP behavior, durable database effects, exact event delivery, and regression cases for changed behavior.
Preserve required static analysis, native checks, migrations, and bounded Kubernetes lifecycle checks where applicable.
S6 must select suites from the requirement ledger and measure each selected job's resource and timeout budget.
Shared infrastructure changes must include every affected selected suite.

Complete CI is no longer an acceptance requirement or a reason to acquire larger runner capacity.
A manual workflow may select bounded business or deployed scenarios with explicit scope.
It must not label their aggregate as complete local certification.
Do not purchase capacity, adopt a self-hosted runner, or weaken local requirements through this decision.
Reconsider complete CI only if a later measured staging design preserves all required scenario topologies within the approved environment.

The S0 artifacts retain their original analysis. Their former complete-CI gate is superseded by this decision.
S1 only records this policy change. S6 owns workflow implementation and final selected-CI acceptance.

## CI policy (2026-12-02)

The owner accepted local commit hygiene, immutable Actions references with Dependabot
version-update proposals, and retention of effective verification while simplifying
incidental implementation constraints in [specification #288](https://github.com/WenHsuanYu/SimpleMatch/issues/288).
This supplements the adopted scope above; the eight workflow responsibilities are not a
requirement for exactly eight files. GitHub issues own implementation and acceptance status.
This decision does not itself retire a gate, enable Dependabot, or establish a new CI PASS.

- Developers and agents check the staged diff before committing using native Git. Retire only
  the CDC whole-history whitespace checker and its exclusive regression coverage under #290.
  The deliberate trade-off is no centralized whitespace check for every pushed commit.
  Keep source revision, build receipts, domain correctness and cleanup validation independent.
- Keep external Actions and remote reusable workflows at verified full upstream commit SHAs
  with release comments. Local composite actions follow the checked-out source; audit their
  nested external references as well. Under #292 use native Dependabot version updates,
  preferably weekly, with maintainer review, release/security assessment and applicable CI.
  No automatic merge, custom SHA manager or assumption of complete vulnerability-alert coverage.
  Document ownership of any references the updater cannot discover.
- Use Git/GitHub source revision and run/attempt identities rather than manually assigned SHAs.
  Identify a pull request synthetic merge checkout as such. Deliver changes by new commits
  rather than rewriting published history. Preserve source-closure and runtime image evidence.
- Retain blocking tests, least privilege, scoped publication authority, bounded resource use
  and failure evidence. Retire tests only under the existing development workflow's test
  lifecycle rules; use actual behavior or established configuration validators where needed.
  Do not retry deterministic verification failures to obtain a passing outcome.
- Separate prerequisite acquisition, compilation/image preparation, business verification
  and cleanup in evidence. Prefer existing task interfaces and same-run reuse; measure before
  introducing cross-job transfer. A genuine failure of
  any required phase remains a failure. No production deployment or full Hosted verifyAll.

### Dependency identity and maintenance

| Identity | Authority and update responsibility |
| --- | --- |
| Project commit | Git computes the object identity; GitHub checkout/run records the tested revision. |
| Remote Action commit | Upstream release commit; Dependabot proposes updates, maintainer verifies provenance and reviews applicable CI. |
| vcpkg registry/tool checkout | Native dependency maintainer verifies the upstream revision; update its consumers coherently with the existing manifest, triplet and tool metadata. |
| Executable checksum | Official release metadata or other trusted reviewed source; tool owner verifies downloaded bytes before use. |
| Reusable container image | Registry manifest digest for the selected platform; image owner verifies provenance, compatibility and security refresh before promotion. |
| Run-owned image | Actual build output and source-bound receipt; the verification run records and checks the identity. A local image ID is not a registry manifest digest. |
| Java dependency versions | Existing Gradle catalog, BOMs and dependency locks; follow the documented affected-module update procedure. |

Review critical immutable dependencies regularly and on relevant security notices. Rotate
verified values with their version and tests, not merely to satisfy a literal assertion.
Pinning inputs does not freeze live APT indexes, all buildpack downloads or port sources,
and does not by itself prove reproducible builds. Preserve existing checksums and locks.
See [Dependencies](../../development/dependencies.md) for the selected pinned vcpkg
bootstrap and Java/Native ownership details; #294 retained pinned bootstrap.

### Source-pinned CI baseline for #289

Baseline `cd151a4240c63d8f253774eddfce37f9184e56eb`: committed source, not the
concurrently modified master worktree. The remote master and local master matched when
inspected. The traditional required-status-check API returned 404 (Branch not protected)
and the applicable branch-rules API returned an empty array. These observations are dated,
not permission to modify repository protection. Recheck settings before changing triggers.

The following map records the baseline and the behavior to retain. The paths column summarizes
the existing trigger families; actual YAML is authoritative for exact patterns and exclusions.
Seven verification workflows select push to master/main and pull requests by paths, plus manual
dispatch. Dependency Submission selects master/main pushes and manual dispatch without paths.

| Workflow | Baseline trigger families | Required behavior and existing verification/evidence seam |
| --- | --- | --- |
| Java | Workflows/setup action, root files, Gradle/build logic, shared Java, tools/proto/services, Docker/k8s/scripts/config | manifestCheck, staticAnalysis, build-logic tests including PmdPolicyTest, root test, FIX certificationTest, Query redisSecurityTest; Java/JUnit and static-analysis reports. |
| Flyway | Workflows/setup action, root files, Gradle/build logic, dependency/bootstrap/migration tools, scripts, shared Java/proto/services, Docker/Compose/k8s/config | dependency-tests:test and verifyPostgres; disposable PostgreSQL, per-owner bootstrap/migration suites and Query JDBC; JUnit/Flyway evidence. |
| CDC | Workflows/setup action, dependency/bootstrap/migration/Kubernetes/recovery tools, checker, root build/settings, Gradle/build logic, Compose/k8s/config/scripts/shared Java/proto/services | manifestCheck, verifyCdc (dependency tests, live OutboxCdcIntegrationTest and recovery evidence tests); Kafka NMT and JUnit. Whole-history whitespace gate is a retirement candidate, not domain coverage. |
| Native | Own workflow, CMake/presets, clang configuration, vcpkg manifest/config, triplets, Native source/tools, proto and shared fixtures | ci-fast configure/build/CTest; pinned tool checkout and package cache; failure logs. |
| Native clang-tidy advisory | Own workflow, LLVM configuration, CMake/presets, vcpkg manifest/config, triplets, proto, matching-engine and Native tools | LLVM 21.1.6 verified tool/runner, full-clang-tidy-report, redacted report; retain approved advisory semantics. |
| Local Resource Lifecycle | Root files, Gradle/build logic, workflows/setup, kind/k8s/Docker, selected scripts/docs/FIX fixtures, evidence/Kubernetes/CI tools and manifest config | Four shell lifecycle contract suites; Python host-capacity tests; command exit status. |
| Focused Business Kubernetes | Own workflow/setup, Native and Java sources/build inputs, proto, tools/config, Docker/k8s/kind/scripts; selected documentation excluded | Pinned kind/kubectl, verifyKubernetes risk-command disposable, source-bound image receipt, actual business assertions/diagnostics/cleanup PASS, capacity evidence and redacted artifacts. |
| Dependency Submission | All master/main pushes; manual dispatch | Gradle dependency graph publication and wrapper validation; contents: write exception for publication only. |

All ordinary jobs declare read-only contents authority; checkout does not persist credentials.
Baseline timeouts are Java/Flyway/CDC/Dependency Submission 30 min, Native 60 min, advisory
90 min, lifecycle 15 min and focused Kubernetes 80 min. Preserve appropriate timeout and
concurrency semantics, failure propagation and diagnostic retention when changing orchestration.
The approved Local five-owner/400-book complete certification remains owned by its runbook
and #286; focused Hosted success is not its replacement.

Historical regression seams in `GithubCiWorkflowContractTest` (retired 2026-12-03;
baseline evidence only, not a current test inventory requirement):

| Requirement | Coverage and failure evidence to preserve |
| --- | --- |
| Trigger and task ownership | Service/Native path selection on push and PR, lifecycle selection on direct push, and selected required task assertions. Actual task execution and missing-task failures remain in the owning workflows. |
| Token authority and immutable Actions | External reference pin shape and bounded permissions; negative fixtures reject a job-level contents: write override and an extra actions: write permission in Dependency Submission. Release provenance and composite dependencies still require #292 verification. |
| Toolchain and image preparation | Java setup before lifecycle tests, disabled unused Paketo bindings, and the immutable builder digest assertion. Actual toolchain compatibility, verified image identity and Kubernetes execution remain the independent acceptance seams; #291 may replace incidental string assertions. |
| Native input/cache and analyzer evidence | Both Native workflows include prospective registry configuration in cache keys; advisory upload runs on failure. Native builds and the analyzer must retain their real exit status and diagnostics. |
| NMT, failure artifacts and cleanup | NMT configuration, JUnit upload on failure, host capacity sampling/finalisation and the selected-run verdict are covered by workflow assertions; lifecycle and Python evidence tests provide behavioral checks. NMT presence alone does not establish observed memory evidence. |

### Baseline risks and follow-up ownership

- #290: CDC uses full history only for its explicit hygiene gate in YAML; CDC evidence also uses
  Git HEAD and dirty status. Verify the remaining task closure with shallow history before
  changing checkout depth. Two historical CDC push failures (46657333915, 46673893782)
  reported a missing Git commit before any CDC assertions. Reuse the existing
  `.githooks/pre-commit` entry point for staged hygiene if an installed hook is used;
  retain its Java and Flyway checks. The documented native Git check also applies without
  installed hooks. No additional hook framework.
- #291 (historical; suite retired 2026-12-03): the former Gradle workflow contract suite
  checked triggers, privileges, required verification, NMT, artifact retention and incidental
  details. The developer retired the entire bespoke YAML test parser and its CI invocation;
  actual Hosted verification, separate Gradle quality tests and independent lifecycle evidence
  remain. No structural workflow-contract suite is currently selected.
  Independent lifecycle Python tests cover capacity evidence.
- #292: remote Action references, including the external Actions called by the shared
  Java/Gradle composite action, are SHA-pinned at the baseline. The local composite
  reference follows the project checkout, not a separate SHA. No Dependabot configuration
  was present. Verify release provenance and updater discovery rather than assuming
  that a pin format proves either.
- #293: verify actual task closures before deduplication; verifyPostgres already depends on
  dependency-tests:test and verifyCdc also selects that suite. In particular, compare
  the two separate Flyway Gradle invocations with the aggregate task graph and observe
  repeated execution or up-to-date behavior and timing before removing the standalone
  invocation. Java and CDC both invoke manifestCheck; do not assume jobs share evidence.
  These are candidates, not authorization to remove independent checks.
  Verify shared trigger inputs and required-check compatibility on the current source.
- #294: both Native workflows and the Matching Docker recipe repeat the vcpkg checkout
  revision; evaluate the smallest common authority that supports all consumers without
  a custom SHA manager. The Native workflows still acquire the CLI online. The baseline tracks vcpkg.json
  but not vcpkg-configuration.json, despite watching the latter in relevant paths/cache keys.
  Preserve those prospective triggers and invalidation inputs; do not describe the absent
  file as an existing registry lock. Preserve the verified checkout and tool checksum policy;
  measure cache and reuse behavior.
- #295: preserve source-bound receipts and the actual image/import/business/cleanup evidence
  already selected by verifyKubernetes. Separate phase failures without weakening the verdict.
  #287 owns HTTPS APT acceptance: Hosted run
  [46689345967](https://github.com/WenHsuanYu/SimpleMatch/actions/runs/46689345967)
  succeeded on this exact baseline, but #287 was still open at inspection. Do not infer
  independent review or every remaining acceptance criterion from that run.

At the baseline inspection, shared master had uncommitted changes in the workflow contract
test, Matching Dockerfile, dependency guidance and Kubernetes build script. They were excluded
from the clean integration branch. #290 owns the checker, CDC workflow, hook and its exclusive
test retirement; #291 owns remaining structural tests; #292 owns updater configuration and
Action references; #293 owns workflow task/trigger changes; #294 owns Native tool acquisition
and dependency guidance; #295 owns Kubernetes image preparation and source-bound
execution. Coordinate shared workflow/test/build files before editing, especially #294's
overlap with #287 and #295. Recheck working-tree and branch ownership before each slice;
do not copy or overwrite unrelated master WIP.

### CI-T05: focused orchestration audit (2026-12-02)

The local audit used the clean integration source
`e28f78b5b4fbe8aebe0cfe585a767ac701c38e53`. The required-status-check
endpoint still returned HTTP 404 (`Branch not protected`) and the applicable
branch rules endpoint returned `[]` at inspection. These are read-only observations;
they do not authorize changing GitHub settings or removing a check name.

| Owner | Representative changed inputs selected on push and PR | Representative inputs outside its scope |
| --- | --- | --- |
| Java | `services/**`, `shared-java/**`, `proto/**`, `config/**`, `tools/**`, `.github/actions/setup-java-gradle/**` | `matching-engine/**` only |
| Flyway | `tools/postgresql-bootstrap/**`, `tools/postgresql-migration/**`, `services/**`, `proto/**`, `deploy/compose/**`, `config/**` | `matching-engine/**` only |
| CDC | `tools/recovery-evidence-verifier/**`, `tools/dependency-tests/**`, `services/**`, `proto/**`, `deploy/compose/**`, `config/**` | `matching-engine/**` only |
| Native | `matching-engine/**`, `proto/**`, `CMakePresets.json`, `cmake/**`, `config/market-reference/approved/local/**`, `vcpkg.json` | `services/docs/**` only |
| LLVM advisory | `matching-engine/**`, `proto/**`, `cmake/**`, `.clang-tidy`, vcpkg manifests/triplets | `services/docs/**` only |
| Lifecycle | `tools/ci/**`, `deploy/k8s/**`, lifecycle scripts and `docs/operations/**` | `services/docs/**` only |
| Focused Kubernetes | `services/**`, `proto/**`, `cmake/**`, `deploy/docker/**`, `tools/**`, `.github/actions/setup-java-gradle/**` | `docs/research/**`; selected `services/docs/**/*.md` excluded |
| Dependency submission | All `master`/`main` pushes and manual dispatch; no path filter | Pull requests do not publish a dependency graph |

These selections are derived from the actual workflow path/branch filters, not
from a Hosted event replay. The representative exclusions do not assert that a
whole directory is never used by a tool; changes to build dependencies must be
re-evaluated if the actual task graph changes. All seven verification workflows
also expose manual dispatch. Java, Flyway, CDC, Native, LLVM, lifecycle and
focused Kubernetes retain their existing job/check names, timeout and concurrency
policy. Each remains the owner of the validations and failure evidence above.

The local `:tools:dependency-tests:test --dry-run` and `verifyPostgres --dry-run`
on this exact source both succeeded (session 63903, seven seconds each for warm
configuration). The aggregate graph selects the dependency suite plus its live
PostgreSQL, JDBC, bootstrap, migration and included-build owners. In historical
Hosted Flyway run 46689345889 at source `cd151a42`, the standalone dependency
suite completed in 59 seconds, while the later `verifyPostgres` logged that suite
as `UP-TO-DATE` and completed in 5m04. This is repeated task selection, not
evidence of executing the suite twice or saving 59 seconds by deleting the first
step. The standalone step remains a useful early failure gate before the
PostgreSQL client installation. Both Native workflows select their own distinct
`ci-fast` and `full-clang-tidy-report` CMake presets; `cmake --list-presets`
confirmed both names. Their separate runner acquisition/cache ownership does
not establish a safe shared-image optimization; see #294's retained-pin decision.

No redundant required execution was established that could be retired safely in
this slice. The before/after workflow task and artifact ownership is therefore
unchanged. The trigger audit did identify two source-backed coverage gaps:
`matching-engine/tests/market_reference_artifact_test.cpp` reads the approved
Local market-reference JSON/checksum under `config/market-reference/approved/local/**`,
so both push and PR Native CI now watch those actual test inputs. Matching
Docker context explicitly admits `cmake/**` helpers, and the source-bound
Kubernetes image fingerprint includes them; Native, LLVM advisory and focused
Kubernetes now watch `cmake/**` if helpers are added in future. Java/Flyway/CDC
ownership is unchanged. The absence of a currently tracked `cmake/` directory
is not interpreted as current executable coverage, and these additional paths
do not certify GitHub delivery until the relevant Hosted event occurs.
Local syntax, task-graph and contract tests can establish only this
bounded conclusion. Actual GitHub path-filter dispatch, effective required-check
compatibility and current-source Hosted failure artifacts remain pending the
authorized external certification in #296. Changes to dependency-publication
authority are owned by the separate #291 candidate and must be verified on the
merged source before #293 closure.
