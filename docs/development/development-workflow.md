# SimpleMatch Development Workflow

This document defines repository-specific development conventions and verification requirements.
Consult the sections relevant to the change; [AGENTS.md](../../AGENTS.md) defines the
repository-wide engineering contracts.

## 1. Start With The Request

Use the owning Issue and applicable specifications, ADRs and service documentation to
establish the current contracts and acceptance criteria.

## 2. Design The Smallest Safe Slice

- **Make invariants structural.** Prefer types, construction rules, validated operations, and
  bounded data structures that enforce invariants without repeated caller checks.
  A local assertion or checked accessor is not an end-to-end invariant proof.
- Preserve ownership and lifecycle boundaries at incompatible interfaces; do not introduce
  wrappers that merely relocate unsafe operations.
- Preserve correctness, failure guarantees and required performance when addressing
  analyzer findings. Follow the [static-analysis change policy](../agents/static-analysis-changes.md).

## 3. Write Tests Before Production Code

For non-trivial behavior changes, establish the failing behavior with the decisive
regression test before implementing the change. Build-logic and non-behavior changes
follow the exceptions below.

Gradle build-logic and convention configuration do not require a parallel TestKit/TDD
suite. Verify such changes by compiling and applying the actual plugins and by
running the existing affected production, Flyway, and static-analysis entry points.
Do not remove these integration gates or claim that retiring build-logic fixtures
proves failure-path behavior. For documentation, formatting, and other changes without behavior impact, use the applicable
[focused checks](#5-validate-in-the-right-order). These changes do not require a new regression test.

### Testing guidance for this repository

- Use Gradle source-set boundaries: production code in `src/main/java`, unit
  tests in `src/test/java`, integration scenarios in `src/integrationTest/java`,
  and reusable test fixtures in `src/testFixtures/java` (`java-test-fixtures`).
  Keep dependencies test-scoped, never depend on another test suite's compiled
  output, and preserve required behavior coverage and explicit external lifecycles.
  Use native `test`, `check` and filters for self-owned tests; avoid redundant task aliases.
  Select `check -x test` for quality-only validation; it does not execute business tests.
  Create additional source sets only for actual tests, not empty directories.
  Apply the same layout to resources. Standalone executables belong in main only
  when they have an independent non-test responsibility.
- Select the smallest sufficient public seam that can falsify each application contract,
  including representative positive and consequential negative cases where applicable.
  Preserve independent Matching writer fencing and crash recovery, Kafka transaction
  visibility, database privilege and business data correctness oracles. For normal Query
  scale-down in a healthy isolated cluster, use native Pod deletion and zero replicas/no Pods;
  test FIX, replay and authorization at their actual application seams. Do not extend this
  normal scale-down assumption to forced deletion or node partitions.

### Test lifecycle

- **Temporary verification.** Follow the native verification policy in
  [AGENTS.md](../../AGENTS.md#verification-and-acceptance). Remove authorized temporary
  scripts after verification; keep them out of commits and permanent test infrastructure.
- **Regression tests.** Add or keep a test only if it provides independent regression coverage for a current requirement.
  Keep the test only if that coverage justifies its maintenance cost.
  After verification, remove low-quality, redundant, or low-value tests and fixtures.
  Retire every migration-only test once its transition has been verified; retain independent
  coverage of current schema, authorization, and business invariants where required.
- **Test retirement.** Before you retire a test, identify what you will remove. Record which verification you will lose.
  Verify which tests or tasks will provide basic regression coverage for requirements that still apply.
  Add coverage only if a current requirement would otherwise lack basic regression coverage.
  Remove the callers and fixtures that serve only the retired test.
- Do not change gate wiring or deadlines without explicit approval.

## 4. Implement Using Repo Conventions

### Java conventions

- Use Java 25 for applicable implementation, refactoring, and tests, with the
  [configured Java toolchain](dependencies.md#java-and-gradle).

### C++ conventions

- Use C++20 with value semantics, RAII, strong types, explicit ownership and bounded resource
  use. Preserve hot-path costs and use `constexpr` and `noexcept` where justified.

### Spring Boot conventions

- Organize Java code by feature or domain, not by technical layer.
- In `services/*`, Lombok may be used narrowly for Spring boilerplate such as required-args
  constructors or logging. Avoid broad annotations such as `@Data`, and keep domain, configuration,
  mutable, validation-heavy, normalization-heavy, custom-equality, or defensive-copy types
  handwritten.
- Use `@ConfigurationProperties` for type-safe configuration binding.
- Use DTOs for boundary contracts instead of exposing persistence entities.
- Follow the [transaction ownership policy](../reference/transaction-and-consistency-policy.md)
  when choosing an application-service boundary and Spring transaction mechanism.
- Keep `JdbcTemplate` confined to thin repository adapters.

### PostgreSQL migration conventions

- Use versioned Flyway migrations for PostgreSQL schema evolution.
- Apply the native Flyway Gradle plugin and declare the owner schema in each PostgreSQL migration module.
- Do not reintroduce runtime migration code paths or one-off schema initialization logic when Flyway
  is the intended owner.
- Use service-qualified Flyway tasks with one owner's migration credentials per environment
  (`FLYWAY_URL`, `FLYWAY_USER`, `FLYWAY_PASSWORD`). Keep migration and runtime credentials
  separate; never expose them in errors or run an unqualified migration across owners.
- Review SQL safety, compatibility, and maintainability before merging.
- Review query plans, indexing, and write/read amplification when a change affects
  performance-sensitive SQL.

### Java documentation conventions

Follow the [Checkstyle configuration](../../config/checkstyle/checkstyle.xml) for required
Javadocs and their format. Document non-obvious API contracts.

## 5. Validate In The Right Order

Choose focused checks for fast feedback and complete the required verification for the
affected contracts. Use native task dependencies to avoid repeating equivalent checks.

### Markdown changes

Run `git diff --check` for Markdown changes. Compare factual claims with the relevant source and evidence.
There is no mandatory automated Markdown link-checking gate; validate active
links and factual claims against current files when changing documentation.

### Local commit hygiene

Before committing, run `git diff --cached --check` on the intended staged changes.
Use `git diff --check` for unstaged changes. These checks detect whitespace errors and
introduced conflict markers; they do not establish source identity or business correctness.
Follow the [CI policy decision](../plans/verification-ci-scope-decision.md#local-commit-hygiene)
for staged hygiene and GitHub source identity. The existing `.githooks/pre-commit`
also runs the staged check when installed via `git config core.hooksPath .githooks`.
The unstaged check is a separate local command. These native Git checks cover the
local changes being committed; they do not retrospectively check every commit in
a multi-commit push. Keep required formatting, static analysis, source-integrity
and domain verification checks.

### Java changes

For Java changes, run the affected service test suite and `./gradlew -q check -x test`.
Run relevant service smoke or certification tests when available for affected contracts,
and complete the owning acceptance criteria.

### PostgreSQL changes

Follow the [migration conventions](#postgresql-migration-conventions) for every SQL change.
Run the applicable native Flyway info, validate or migrate task and migration-focused
PostgreSQL integration tests to verify the resulting schema and migration ownership.
Run affected repository or service tests, including relevant service verification when
startup or integration behavior changes.

### Native changes

- Use `dev` for normal local native validation.
- Use `ci-messaging` to reproduce the pull-request Native Runtime gate,
   `ci-fast` for core-only CI-style checks, or `ci-sanitize` for core ASan/UBSan.

### Deployment tests

Before you apply deployment resources or inject a deployment fault, verify the prerequisites for the selected runtime and operation.

- **Docker.** Verify that the selected Docker daemon and context are usable.
- **kind.** Verify the cluster and Kubernetes context.
  Verify Docker availability when the operation creates a cluster, loads images, or manages node containers.
- **Kubernetes.** Verify API access, context, and namespace. Apply requirements for local Docker and node topology only when the operation needs them.

Before a live change, fault injection, or cleanup, verify the exact target and who owns it.
For cleanup, follow the [resource lifecycle rules](../operations/local-resource-lifecycle.md#1-cleanup-ownership-and-ordering).
For certification, follow the selected runbook for source and image identity, topology, evidence, and cleanup.
Prefer the incremental development loop below for focused application changes
in an authorized reusable development environment. Verify ownership and current
inputs before reuse; a retained failed run is not a development target by default.
Apply scenario-specific prerequisites only when the scenario depends on them.
These can include trading day, approved artifact or session barrier.
For normal Kind bootstrap, use native readiness; collect control-plane
details on failure rather than adding repeated stability gates.
For Local scenarios, use native AMD64 image acquisition and import,
then actual workload readiness and business assertions. Follow the
[kind image transport and recovery guidance](../operations/local-resource-lifecycle.md#kind-worker-image-execution-and-recovery).
When creating kind on Docker Desktop, share only `/tmp/simplematch-kubernetes-coordination` for this operation.
Verify its private permissions and ownership before sharing it with the VM.
The Kubernetes Jupiter preflight verifies required inputs, identities, and runtime prerequisites.
Keep memory, CPU, Docker storage, and worker filesystem capacity out of this preflight.
If a required preflight fails, stop before the affected operation. Record the precondition failure.

#### Incremental local Kubernetes development

Use a reusable, explicitly owned development cluster for the normal inner
loop. Run focused tests first, then rebuild only the affected application
images and their changed dependency closure using the normal incremental
build facilities. Do not rebuild the cluster, unaffected images or persistent
dependencies just to change application code.

**Local lifecycle.** Prefer reusing the
authorized Local cluster and avoid unnecessary duplicate backends as an
operational practice. Operators serialize fixed-tag verification and
coordinate business and isolated Native Kafka fixtures across worktrees. Local and
Hosted verification do not require an empty Docker or Kubernetes inventory.
Native tools report actual resource allocation and startup failures. Never
stop, adopt or delete a retained failed run or canonical/foreign cluster
without exact ownership and explicit authorization.

Use JUnit/CTest and independent dependency containers for L0/L1 unless a real
Kubernetes API contract requires its small isolated fixture. L2/L3 may reuse
an explicitly authorized compatible development environment and source-bound
evidence; preserve the three Kafka brokers (RF3/minISR2), five Matching owners,
required scheduling constraints and domain oracles. Select Fresh Kind only
for cluster bootstrap or when safe isolation cannot otherwise be established.
Fresh business state and a fresh cluster are distinct; use native rollout,
Jobs and owned namespaces, not a custom reset or cluster manager. All Local
Kubernetes verification uses the operator-owned `simplematch-local` cluster
and its explicit kubeconfig. The existing Hosted runner alone creates a
private, run-owned cluster. Neither name grants ownership.
Preserve State is an operation on an already authorized deployment, not
a third mode. Fresh-state Jupiter runs create `simplematch-run-<runid>` and
their own dependencies; never erase another namespace.
Telemetry
is opt-in on the same owned environment except where the selected acceptance
requires it. Recovery preserves the original authoritative dependencies.

If resource allocation fails, attribute actual consumption to processes and
resource lifetimes before tuning the host. Inotify instances, watches,
per-process FD limits and system-wide file handles are distinct. FD references
are not unique kernel objects; a high snapshot alone does not prove a leak.
Do not add permanent FD inventories or gates or weaken OOM monitoring.

For Local Kind deployments, load
the current image under the selected local tag into every eligible node
before replacing the affected workload. Keep the current Local tag and
serialization policy. A load alone does not update existing containers.
Use the owning Deployment or StatefulSet's normal rollout and wait for
readiness, then exercise the relevant domain assertions. A completed Job
requires a new owned execution when its behavior must be retested.
Do not infer rollback to an earlier image from a mutable tag or Pod template.

Matching replacement must follow ADR-0023's normal StatefulSet/Kubelet lifecycle,
session image identity, Kafka producer fencing, replay and business readiness
contracts. Healthy replacement alone does not revoke OPEN; actual pause,
interruption or Gateway restart requires reconciled manual OPEN. Do not force
takeover while predecessor termination is unknown. Do not
assume mixed-version compatibility or restart authoritative dependencies
without a compatible migration/recovery plan. If an affected schema,
artifact, topic, offset, checkpoint or trading session is incompatible,
use an isolated scenario with the required initial state instead.

Leave unused node images to native kubelet image garbage collection; do not
add an image manager or prune after each rollout. Follow the
[image-cache policy](../operations/local-resource-lifecycle.md#4-kubelet-image-cache-policy).
Unused preloaded images can be collected under disk pressure even if their
tag is current: reload before replacement if necessary.
Do not rely on GC to reset business data or
immediately reclaim a particular number of bytes.

Incremental results are evidence for their actual scope. Follow the
[L0–L3 Spec acceptance policy](../verification/local-production-like-certification.md#spec-level-acceptance-policy)
for complete backend deployment acceptance. The owner-approved policy permits
normal build caches and scenario-specific isolation; no global aggregate or
new cluster is mandatory for Spec closure. Automated Local Jupiter runs default
to the [persistent Local cluster](../verification/local-production-like-certification.md#persistent-local-cluster).
This reuses Nodes and image caches, not business data. It creates a fresh
scenario namespace with its own dependencies, then deletes only that original
namespace generation. Storage reclamation follows the native StorageClass
policy; unrelated namespaces and PVs are not test prerequisites or cleanup
targets. Ordinary development rollouts retain compatible application state;
they are not the fresh-state Jupiter scenario. The operator must separately
authorize any reset of developer data; never introduce a keep-test-resources flag.
Existing Gradle/CI test selection and failure propagation remain intact.

#### Deployment test failures

Diagnose failures using native test output and bounded redacted diagnostics.
Record material unresolved blockers and milestone acceptance on the owning Issue, not each attempt.
Use redacted evidence. Remove credentials, bearer tokens, Secret values, raw FIX or account payloads, and unredacted environment values.
Preserve authoritative data and Kafka offsets. Use the required assertions and timeouts to verify a fix.
When a failure establishes a necessary regression contract, retain its decisive test or update the applicable current specification.

### Repository-wide validation commands

- Java module build or test examples:
    - `./gradlew :shared-java:simplematch-contracts:build`
    - `./gradlew :services:quickfix-gateway:test`
    - `./gradlew :services:account-service:test`
    - `./gradlew :services:risk-service:test`
- Static analysis:
    - `./gradlew -q check -x test`
    - This compiles owned Java with blocking Error Prone checks; Checkstyle, PMD category rulesets,
      and SpotBugs with FindSecBugs remain blocking for every configured Java source set,
      including tests and test fixtures. Generated and external Java are excluded.
    - `config/ast-grep/` defines custom ast-grep rules (target version 0.45.0) preventing deprecated
      APIs (`deprecated-java-apis.yml`) and auto-commit Kafka consumers
      (`kafka-consumer-auto-commit.yml`). Follow these rules when writing Java or native C++ code;
      run `ast-grep scan --config config/ast-grep/sgconfig.yml` locally when installed. It is not
      wired to a Gradle `sourceLint` task or hosted CI. See the
      [rule catalog](../reference/java-code-quality-rule-catalog.md).
- Flyway migrations:
    - Migrations run via the Flyway CLI container image (`deploy/docker/Dockerfile.flyway-runner`)
      in Kubernetes and via the Flyway Java API in tests (no Flyway Gradle plugin is applied).
- Local automation:
    - `git config core.hooksPath .githooks`
    - The commit-message hook requires `commitlint` on `PATH` or an offline
      installation under `~/.config/commitlint`.
    - Installed pre-commit hooks reject staged whitespace errors and introduced conflict markers.
    - Installed pre-commit hooks run targeted Gradle compile/checkstyle checks for staged Java or
      Gradle changes.
    - Installed pre-commit hooks also validate Flyway migration naming and directory placement.
- CI automation:
    - GitHub Actions enforces `./gradlew check` for repo-wide Java compilation, blocking
      quality checks and the ordinary Java test suite for Java-related changes. Local runs may add `-q` to
      reduce lifecycle noise while retaining actionable diagnostics.
    - GitHub Actions runs PostgreSQL integration checks with Flyway's native API for
      Flyway-managed services.
    - The Native Runtime job in Native Verification uses the `ci-messaging`
      CMake and CTest presets. It builds the production Matching executable
      and runs existing core, adapter, telemetry, startup and liveness tests;
      real Kafka integration and approved Local artifact tests remain
      in full Local verification. Clang-tidy and sanitizers remain separate.
- Native build:
    - `cmake --preset dev`
    - `cmake --build --preset dev --parallel`
    - `ctest --preset dev`
      Use `ci-fast`, `ci-messaging`, `ci-sanitize`, or `release` presets as needed.
      See the [native verification interface](../verification/native-verification.md).

If the change spans both Java and native code, validate both sides before closing the task.

### Spec-level deployment acceptance

Select the necessary L0–L2 owner tests for each implementation ticket.
After its implementation tickets are accepted, complete the Spec's L3
backend deployment and representative business acceptance. Follow the
[certification runbook](../verification/local-production-like-certification.md#spec-level-acceptance-policy)
for evidence and cleanup. Select the required native entry points.

## 6. Keep Documentation In Sync

Whenever paths, behavior, or boundaries change, update the documentation in the same change set.

- Update README when the structure or build entry points change.
- Keep active documents limited to current specifications, procedures and ADRs/plans for current or ongoing work.
  Archive only retired ADRs and design plans under `docs/adr/archive/` and
  `docs/plans/archive/`, preserving their original design text without execution
  logs or retrospective amendments. Archived documents are not current contracts.
  Never append dated change logs, test results or progress inventories to repository documents.
- Use Git commits for change history. Record material blockers and milestone
  acceptance on the owning Issue, not individual verification runs.
- Update docs/reference/runtime-configuration.md when configuration keys or defaults change.
- Update docs/development/dependencies.md when build or dependency expectations change.
- Keep file and folder names consistent across docs and the actual repository layout.
