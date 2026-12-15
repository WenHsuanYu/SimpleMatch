# SimpleMatch Development Workflow

This document defines the default development workflow for changes in this repository. It is
intended to guide feature work, refactoring, debugging, and cross-service changes so that
implementation, documentation, and verification stay aligned.

## 1. Start With The Request

Before you edit, identify the smallest concrete change that satisfies the request.

- Read the owning GitHub Issue, applicable ADR/plan, README, and service docs.
- Identify the exact services, modules, and files affected.
- Write down acceptance criteria in plain language.
- Separate must-have behavior from nice-to-have follow-ups.
- If the change crosses service boundaries, data flow boundaries, or failure domains, treat it as a
  distributed-systems design problem, not just a code change.

If the user requests diagnosis, establish the cause or the remaining uncertainty first.
Implement a fix when the requested scope includes it.

## 2. Design The Smallest Safe Slice

Design the solution before implementation, but keep it small enough to deliver in one slice.

- Prefer vertical slices over broad platform refactors.
- Keep dependencies pointed inward and responsibilities narrow.
- Delete before replacing. Remove unnecessary requirements and abstractions (over-design);
  use native tools or direct implementations for necessary behavior (over-engineering);
  retain the decisive independent regression seam (over-testing).
- Document key decisions: ownership, idempotency, retries, consistency, and failure handling.
- Before selecting implementation tools, identify the problem's invariants, valid and invalid
  states, resource lifetimes, concurrency and failure model, and expected workload. Compare
  appropriate data structures, algorithms, and design patterns by their correctness guarantees,
  asymptotic and measured costs, maintainability, and compatibility constraints. Prefer the
  smallest interface that makes the chosen guarantees clear; do not select a pattern merely
  because it is modern or appears in an example.
- For PostgreSQL changes, design the versioned Flyway migration, compatibility expectations, and
  verification plan before editing.
- If the change involves a distributed system concern, evaluate the relevant cloud design patterns
  explicitly, not implicitly.

### Required design principles

- Apply SOLID principles to classes, modules, and interfaces.
- Prefer single-responsibility components with clear boundaries.
- Use abstractions for policies and infrastructure details for implementation.
- Add generality only for demonstrated current needs.
- **Make invariants structural.** Prefer types, construction rules, validated operations, and
  appropriately bounded data structures that make invalid states difficult to represent and
  prevent callers from repeatedly re-establishing the same preconditions. Examine lifetime,
  mutability, capacity, ordering, and concurrency constraints as part of the design; do not
  mistake a local assertion or checked accessor for an end-to-end invariant proof.
- **Isolate incompatible interfaces at deliberate seams.** Keep platform, protocol, vendor,
  persistence, and other low-level contracts behind focused, type-safe interfaces when doing
  so reduces caller knowledge and centralizes lifecycle, ownership transfer, validation, and
  error translation. Apply RAII or other suitable lifetime-management patterns for acquired
  resources, but choose an abstraction that matches the resource's actual semantics; a thin
  wrapper that only moves unsafe operations elsewhere is insufficient.
- **Separate correctness from optimization and tool compliance.** Establish observable
  behavior, failure guarantees, allocation/concurrency budgets, performance requirements, and
  compatibility constraints before changing code. Use tests, static analysis, source-level
  reasoning, and measurements as complementary evidence. Treat warnings as design signals,
  not independent defects or targets for cosmetic suppression; retain a justified low-level
  exception when replacing it would weaken a required contract.

### Cloud design pattern checklist

For multi-service work, evaluate patterns such as:

- Outbox for reliable event publication.
- Retry for transient failures only, with bounded attempts.
- Circuit Breaker for failing dependencies.
- Bulkhead for isolating resources and blast radius.
- CQRS or Materialized View for read-heavy projections.
- Cache-Aside for Redis-first read paths.
- Sharding for routing or partitioned workloads.
- Gateway Routing for service boundary control.
- External Configuration Store for environment-specific settings.
- Saga or Choreography when a business transaction spans services.

Use patterns deliberately. Do not force a pattern just because it exists.

## 3. Write Tests Before Production Code

Follow this sequence for every non-trivial behavior change, except Gradle
build-logic/convention changes, which follow the separate verification policy below.

1. Define the failing behavior first.
2. Write or update the smallest test that fails because of the problem.
3. Implement the minimum code required to make the test pass.
4. Refactor only after the test passes.

Gradle build-logic and convention configuration do not require a parallel TestKit/TDD
suite. Verify such changes by compiling and applying the actual plugins and by
running the existing affected production, Flyway, and static-analysis entry points.
Do not remove these integration gates or claim that retiring build-logic fixtures
proves failure-path behavior. For documentation, formatting, and other changes without behavior impact, use the applicable
[focused checks](#5-validate-in-the-right-order). These changes do not require a new regression test.

Flyway Gradle tasks take native JDBC URL, username and password settings
(`FLYWAY_URL`, `FLYWAY_USER`, `FLYWAY_PASSWORD`). Invoke one owner per
credential environment; never run an unqualified migration across owners.
Keep migration credentials separate from application runtime credentials and
do not expose credentials in errors. Verify the resulting schema and migration
ownership through the existing PostgreSQL integration tests.

### Testing guidance for this repository

- Write focused unit tests for pure logic and domain rules.
- Write integration tests for Spring context, database, messaging, and service wiring.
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
- Write smoke or certification tests when a service has an external entry point.
- Keep each test focused on one behavior.
- Use descriptive test names that state the scenario and outcome.
- **Test the SimpleMatch boundary.** Prefer the
  smallest representative positive and consequential negative at the highest
  existing behavior seam that can falsify the application's contract. Trust
  native tools for normal supported infrastructure operations. Do not
  independently certify Docker/CRI/Linux/CNI internals, repeat equivalent
  fault matrices, or retain temporary parity harnesses. Lower-level evidence
  is justified only when an explicitly selected application invariant or
  fault cannot be observed at a higher seam. For normal Query scale-down,
  use Kubernetes Pod deletion and zero replicas/no Pods; test FIX, replay
  and authorization at their actual application seams. This assumes a
  healthy isolated cluster without forced deletion or node partitions.
  Matching's independent writer fencing and intentional crash recovery,
  Kafka transaction visibility, database privilege and business data
  correctness remain necessary application contracts.

### Test lifecycle

- **Temporary verification.** Use native tools and executed assertions to determine success.
  Retire existing and avoid new verification-generated JSON files, even temporary files,
  unless the owner explicitly agrees to their necessity. Prefer in-memory data and native streams.
  Use failing tests to locate the underlying implementation or design defect.
  Remove temporary scripts after verification. Keep these scripts out of commits and permanent test infrastructure.
- **Regression tests.** Add or keep a test only if it provides independent regression coverage for a current requirement.
  Keep the test only if that coverage justifies its maintenance cost.
  After verification, remove low-quality, redundant, or low-value tests and fixtures.
  Retire every migration-only test once its transition has been verified; retain independent
  coverage of current schema, authorization, and business invariants where required.
- **Test retirement.** Before you retire a test, identify what you will remove. Record which verification you will lose.
  Verify which tests or tasks will provide basic regression coverage for requirements that still apply.
  Add coverage only if a current requirement would otherwise lack basic regression coverage.
  Remove the callers and fixtures that serve only the retired test.
- Coordinate independent Runtime changes with #341 and existing tooling,
  observability and integration owners. Reuse compatible source-bound evidence
  under the L0-L3 acceptance policy. Do not reopen retired requirements or
  recreate retired tooling for historical parity. Do not change gate wiring
  or deadlines without explicit approval.


### JUnit 5 best practices

- Use `@Test` for standard cases and `@ParameterizedTest` for data-driven cases.
- Follow the Arrange-Act-Assert structure.
- Use `@DisplayName` for human-readable test names.
- Keep tests independent and idempotent.
- Use `@SpringBootTest` only when a full application context is required.
- Prefer narrower test slices when the behavior can be isolated.
- Use Testcontainers when a real dependency is needed for trustworthy integration coverage.

## 4. Implement Using Repo Conventions

Implement the smallest production change that makes the tests pass.

### Java conventions

- Use Java 25 for applicable implementation, refactoring, and tests, with the
  [configured Java toolchain](dependencies.md#java-and-gradle).
- Combine Joshua Bloch's Effective Java rigor (immutable values, clear API contracts, defensive
  checks, minimal mutability) with Brian Goetz's idiomatic modern Java. Prefer records for simple
  immutable carriers; use sealed interfaces, exhaustive pattern matching, and virtual threads
  when they improve correctness, clarity, or the workload's concurrency model.

### C++ conventions

- Use C++20 for applicable implementation, refactoring, and tests. Favor Jason Turner's
  modern value-oriented C++ style: RAII, strong types, const-correctness, value semantics,
  `constexpr` and `noexcept` where justified, explicit ownership, and bounded resource use.
- Prefer concise, readable, lifetime-safe code and zero-overhead abstractions with demonstrable
  value. Avoid adding wrappers or generality merely to satisfy an analyzer.

### Spring Boot conventions

- Organize Java code by feature or domain, not by technical layer.
- Use constructor injection for required dependencies.
- Keep dependency fields `private final`.
- In `services/*`, Lombok may be used narrowly for Spring boilerplate such as required-args
  constructors or logging. Avoid broad annotations such as `@Data`, and keep domain, configuration,
  mutable, validation-heavy, normalization-heavy, custom-equality, or defensive-copy types
  handwritten.
- Use `@ConfigurationProperties` for type-safe configuration binding.
- Use profiles for environment-specific behavior.
- Use DTOs for boundary contracts instead of exposing persistence entities.
- Use Bean Validation for request validation.
- Follow the [transaction ownership policy](../reference/transaction-and-consistency-policy.md)
  when choosing an application-service boundary and Spring transaction mechanism.
- Keep `JdbcTemplate` confined to thin repository adapters.
- Use SLF4J with parameterized logging.

### PostgreSQL migration conventions

- Treat schema changes as first-class code changes, not operational afterthoughts.
- Use versioned Flyway migrations for PostgreSQL schema evolution.
- Apply the native Flyway Gradle plugin and declare the owner schema in each PostgreSQL migration module.
- Keep migration SQL, repository code, service code, tests, and docs in the same change set.
- Do not reintroduce runtime migration code paths or one-off schema initialization logic when Flyway
  is the intended owner.
- Review SQL safety, compatibility, and maintainability before merging.
- Review query plans, indexing, and write/read amplification when a change affects
  performance-sensitive SQL.

### Java documentation conventions

- Document public and protected members with Javadocs.
- Document complex package-private or private members when they are not obvious.
- Start every Javadoc comment with a concise summary sentence ending in a period.
- Use `@param`, `@return`, and `@throws` where applicable.
- Use `@see` for related types or members.
- Use `{@code}` for inline code and `<pre>{@code ... }</pre>` for code examples.

### Code quality expectations

- Keep methods small and readable.
- Prefer explicit names over clever names.
- Remove duplication only after it is clearly proven.
- Keep classes focused and easy to test.
- Prefer stateless services and isolated side effects.

## 5. Validate In The Right Order

Run validation in the order that gives the fastest useful feedback.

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

1. Run the narrowest relevant unit or integration tests first.
2. Run the service test suite for the touched module.
3. Run `./gradlew -q check -x test` for Java changes.
4. Run the relevant service smoke or certification test when available.

### PostgreSQL changes

For every SQL change, follow the [migration conventions](#postgresql-migration-conventions).
Complete the applicable validation steps below.

1. Run migration-focused tests and any affected repository or service tests.
2. Run the relevant Flyway info, validate, or migrate task for the touched service.
3. Review the final SQL for PostgreSQL safety, compatibility, and maintainability.
4. Review indexing and execution-plan implications for performance-sensitive changes.
5. Run the relevant service verification when the schema change affects startup or integration
   behavior.

### Native changes

1. Run the narrowest native build or test target first.
2. Use `dev-debug` for normal local native validation.
3. Use `ci-messaging` to reproduce the pull-request Native Runtime gate,
   `ci-fast` for core-only CI-style checks, or `ci-sanitize` for core ASan/UBSan.

### Deployment tests

Before you apply deployment resources or inject a deployment fault, verify the prerequisites for the selected runtime and operation.

- **Docker.** Verify that the selected Docker daemon and context are usable.
- **Compose.** Verify the Docker prerequisites. Identify the Compose project and configuration you will apply.
- **kind.** Verify the cluster and Kubernetes context.
  Verify Docker availability when the operation creates a cluster, loads images, or manages node containers.
- **Kubernetes.** Verify API access, context, and namespace. Apply requirements for local Docker and node topology only when the operation needs them.

Before a live change, fault injection, or cleanup, verify the exact target and who owns it.
For cleanup, follow the [resource lifecycle rules](../operations/local-registry-resource-lifecycle.md#1-cleanup-ownership-and-ordering).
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
[kind image transport and recovery guidance](../operations/local-registry-resource-lifecycle.md#kind-worker-image-execution-and-recovery).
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
coordinate business and Native Lease fixtures across worktrees. Local and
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

Use the existing image transport for that environment. Prefer immutable
registry references where already supported; for direct Kind import, load
the current image under the selected local tag into every eligible node
before replacing the affected workload. Keep the current Local tag and
serialization policy. A load alone does not update existing containers.
Use the owning Deployment or StatefulSet's normal rollout and wait for
readiness, then exercise the relevant domain assertions. A completed Job
requires a new owned execution when its behavior must be retested.
Do not infer rollback to an earlier image from a mutable tag or Pod template.

Matching replacement must follow the existing admission, session image
identity, Lease fencing, replay and READY/manual OPEN contracts. Do not
assume mixed-version compatibility or restart authoritative dependencies
without a compatible migration/recovery plan. If an affected schema,
artifact, topic, offset, checkpoint or trading session is incompatible,
use an isolated scenario with the required initial state instead.

Leave unused node images to native kubelet image garbage collection; do not
add an image manager or prune after each rollout. Follow the
[image-cache policy](../operations/local-registry-resource-lifecycle.md#6-kubelet-image-cache-policy).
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
    - Install the pinned ast-grep once with `cargo install --locked ast-grep --version 0.45.0`.
      Run `./gradlew sourceLint` explicitly on the local workstation to execute the Java/Native
      source-contract rule fixtures and scan. This opt-in developer check is not an implicit
      dependency of `check -x test` or hosted CI. See the
      [rule catalog](../reference/java-code-quality-rule-catalog.md).
- Flyway examples:
    - `./gradlew :services:risk-service:flywayInfo`
    - `./gradlew :services:risk-service:flywayMigrate`
    - `./gradlew :services:risk-service:flywayValidate`
- Local automation:
    - `git config core.hooksPath .githooks`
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
      real Kafka/Lease integration and approved Local artifact tests remain
      in full Local verification. Clang-tidy and sanitizers remain separate.
- Native build:
    - `./gradlew nativeTest` configures, builds, and executes the existing `dev-debug` CTest suite.
      Use `-PnativePreset=<preset>` to select `full-native-dev`, `ci-fast`,
      `ci-messaging`, or `ci-sanitize`.
      See the [native verification interface](../verification/native-verification.md).
    - `cmake --preset dev-debug`
    - `cmake --build --preset dev-debug --parallel`
    - `ctest --preset dev-debug`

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

## 7. Delivery Checklist

Before you consider a task done, confirm all of the following:

- The acceptance criteria are met.
- The applicable focused checks and complete test suites pass.
- Static analysis passes for Java changes.
- Documentation matches the actual implementation.
- Any new file or folder names are reflected in docs and build files.
- Follow-up work is explicitly recorded if it was intentionally deferred.
- The handoff records any limits the user set on diagnosis, validation, staging, or committing.
- The final diff is consistent with the requested change. For code changes, check for unexplained
  literals, shared mutable state, overgrown adapters, and unresolved design risks.

## 8. Practical Default Sequence

Use the linked sections in order. Apply the steps for the type of change.

1. [Start with the request](#1-start-with-the-request) and [design the smallest safe slice](#2-design-the-smallest-safe-slice).
2. [Write tests before production code](#3-write-tests-before-production-code) and [implement using repo conventions](#4-implement-using-repo-conventions).
3. [Validate in the right order](#5-validate-in-the-right-order).
4. [Keep documentation in sync](#6-keep-documentation-in-sync) and [complete the delivery checklist](#7-delivery-checklist).

## 9. When To Escalate Design Work

Pause and do a deeper design pass when the change involves:

- A new service boundary.
- A new event stream or topic.
- Cross-service consistency or idempotency.
- Retry, circuit breaking, or bulkheading.
- Read-model projections or caching.
- New configuration surfaces or environment-specific behavior.
- A change that would cause shotgun surgery across many files.

In those cases, prefer a short design note or implementation plan before coding.
