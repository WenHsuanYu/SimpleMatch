# Standard-First Verification Tooling Simplification — Specification

Status: **Specification / ready for ticket decomposition; not implemented**. Date: 2026-12-05. Scope: Local verification and focused CI tooling. This specification builds on the existing research and ordered implementation plan; it does **not** approve a push, merge, extra branch/worktree, modification of unrelated WIP, or manipulation of canonical resources.

**2026-12-09 controlling amendment:** #310 mandatory memory measurements and
static estimates are retired. #329 uses the selected Docker context, unique
run cluster name, private kubeconfig and native Kind lifecycle rather than
daemon/cluster/Node/volume identity inventories. These decisions supersede
the corresponding historical retention requirements below, not the business
oracles or CI wiring. See #326 for the current implementation receipts.

## Problem Statement

SimpleMatch's test and verification infrastructure uses a substantial volume of custom Java, Python and shell code alongside mature tools that already provide related functionality. Its CDC source guard compares the entire Git HEAD even though its separately computed fingerprint covers only selected effective inputs, so a concurrent commit unrelated to CDC can invalidate a lengthy otherwise-successful Local verification. Separate source fingerprint inventories, post-Kustomize resource selection, CLI-output parsing, evidence formats, auxiliary observation transports and diagnostic collectors raise the ongoing cost of dependency upgrades, debugging and onboarding.

The user wants **less custom infrastructure, not weaker correctness**. A reliable result must be attributable to one fixed source revision, and the standard tools already adopted by the project should be the primary implementation. Where a standard CLI cannot prove a business, safety or distributed-systems invariant, the smallest necessary domain oracle must remain.

There is **no universal industry standard prescribing zero lines of tooling code**. Here, “industry standard” means using the first-party capabilities of Git, Gradle, JUnit, Testcontainers, Kubernetes/Kustomize/kubectl, Flyway, LLVM/clang-tidy and standard CI artifact formats before inventing project-specific infrastructure. Each deletion must be justified by behavioral equivalence, not line count.

## Solution

Deliver a **three-stage, standard-first refactor** via independently verifiable slices:

1. **Isolate verification input first.** Run signed-off Local verification against an unchanged, exactly identified checkout/worktree or Hosted CI checkout; distinguish developer feedback from certifiable evidence. Treat Git revision as provenance, and require a precise guard for any effective mutable inputs that can still change during execution. Keep resource ownership and cleanup independent of Git isolation.
2. **Make inputs and deployments declarative.** Use Gradle's actual task input model and artifact metadata for source/build responsibilities, and use scenario-specific Kustomize overlays/components for Kubernetes selection and transformations. Remove overlapping Java-maintained inventories and dynamic rewrites only after proving rendered resource equivalence and identity/permission negative cases.
3. **Retire unnecessary auxiliary tooling using native capabilities.** Favor the already adopted clang-tidy runner and structured output, kubectl/Kubernetes resource observations, existing jq, JUnit XML, CI artifacts, Testcontainers and Flyway. Use a third-party mainstream CLI only after an executable comparison proves a net maintenance benefit. Permit only a tiny CLI/Gradle task adapter when necessary; prohibit a new generic validation/diagnostic framework. Preserve minimal purpose-built domain assertions if a CLI cannot represent their semantics.

### Definition of simplicity

Priority L0: **no project-specific code** when native CLI/task/functionality covers the same contract. Priority L1: **thin orchestration only**, carrying options, run identity, timeouts, and explicit output/error propagation. L2 exception: the **smallest testable domain oracle** for exact Kafka records, database grants, causal recovery, ownership, cgroup/OOM evidence or equivalent nonstandard contract. Do not migrate Java complexity into oversized YAML, shell, jq expressions, or a new DSL; deleting a wrapper without reducing its total maintenance burden does not count as success.

## User Stories

1. As a Local verification maintainer, I want each acceptance run pinned to one source revision so that its verdict describes the actual code under test.
2. As a developer using separate worktrees, I want unrelated commits made elsewhere not to fail my independent CDC validation.
3. As a developer with uncommitted work, I want focused feedback to remain possible while being clearly distinguished from committed-source certification.
4. As an auditor, I want effective build/test inputs and source provenance recorded without several handwritten file inventories.
5. As an auditor, I want a changed, added, removed, or missing effective source input during verification to be rejected rather than silently accepted.
6. As a CI maintainer, I want hosted checkout provenance to come from the triggering commit and ordinary CI task outcomes rather than duplicate success receipts.
7. As an operator, I want disposable Docker/Kafka/DB/kind resources scoped to the originating run so that a different worktree cannot accidentally be modified or cleaned up.
8. As a Kubernetes maintainer, I want risk-command and resting-buy resource selection declared in Kustomize so that resource changes have one authoritative manifest description.
9. As a Kubernetes maintainer, I want namespace, image and labels rendered declaratively where equivalent, so that Java does not need to duplicate Kubernetes transformation logic.
10. As a security reviewer, I want namespace UID, original resource identity, RoleBinding subjects, NetworkPolicy, ServiceAccount, credentials and cleanup refusals to retain their fail-closed behavior.
11. As a Gradle maintainer, I want source sets and task inputs derived from the owning build configuration so that adding a module does not silently desynchronize hand-maintained hashes.
12. As a Native maintainer, I want clang-tidy to produce native structured diagnostics so that CI is not coupled to fragile progress-line regular expressions.
13. As a Native reviewer, I want every tracked translation unit and relevant enabled check accounted for so that switching output formats cannot hide warnings or missed scans.
14. As a CI maintainer, I want advisory host and runtime diagnostics collected using existing platform tools where adequate so that supporting evidence does not become a separate test framework.
15. As a reliability reviewer, I want container identity, cgroup memory peaks, OOM events, and abnormal resource changes still proved when aggregate metrics are insufficient.
16. As a test author, I want generic JSON structure validation handled by existing JUnit/jq or mature JSON Schema tooling when justified so that custom parsers can be retired.
17. As an operator, I want recovery evidence rejected when required events, fields, barriers or source identities are missing or inconsistent, regardless of which tool formats the report.
18. As a Kafka engineer, I want to determine experimentally whether official Kafka tools or kcat JSON records plus job logs can replace a custom observation transport without losing Kafka session, offset, header, transactional visibility or timeout semantics.
19. As a distributed-systems reviewer, I want Atomic Matching Publication, Committed Recovery Boundary, downstream replay and critical database-before-ACK semantics preserved as executed domain assertions.
20. As a database security reviewer, I want Flyway-owned migrations and authenticated least-privilege probes retained rather than replaced with superficial schema checks.
21. As a Market Data owner, I want Market Data Source Consumption Completeness and Latest Committed Market Data Snapshot verification unaffected by tooling retirement.
22. As a maintainer, I want every proposed tool deletion accompanied by an old/new consumer inventory, a negative-oracle comparison and an explicit decision to retire or retain.
23. As a reviewer, I want clear proof that the custom tooling surface has decreased without moving complexity into a different language or increasing external dependency risk.
24. As a release reviewer, I want the full original Local and focused CI gates to remain authoritative; if another issue blocks them, I want the result reported as blocked rather than green.

## Implementation Decisions

### Existing seams and ownership

Use the **highest existing behavior seam**, not custom assertions about private helper methods:

- **Source/CDC seam:** the existing Gradle-run JUnit CDC integration owner operating on real PostgreSQL, Kafka and Connect, with the owning evidence and source-change negative cases. Git provenance and effective-input validation are separate concerns.
- **Kubernetes seam:** render the selected declarative scenario, validate strict schema and security policy, then exercise only owned disposable cluster resources and external JDBC/Kafka/FIX/gRPC behavior in the existing JUnit Kubernetes owner.
- **Native seam:** the existing CMake/CTest compilation/test path and pinned clang-tidy analysis of the compilation database; rely on tool-generated diagnostics and actual execution results.
- **Evidence seam:** existing JUnit assertions and structured test/artifact outputs, with CLI structural validators only when they independently reject malformed evidence.
- **Business semantics seam:** authenticated PostgreSQL/Flyway, raw Kafka observation and matching/market-data recovery tests must remain capable of demonstrating exactly their existing guarantees.

Do **not** add a generic framework/interface for invoking tools. Create an adapter only when there are genuinely multiple implementations of a necessary dependency. Where the original tool is the correct owner of behavior, invoke it directly.

### Phase I — isolate and simplify source consistency

**I1 — Controlled verification checkout.** Before changing guards, define and test a workflow using an existing authorized, nonshared and fixed-revision validation checkout or the ordinary Hosted CI checkout. Never adopt an agent's active worktree. Independent worktree HEAD/index/working files do not imply independent containers, ports, namespaces or registries: keep external resources run-owned and enforce original-instance cleanup authority. Do not create additional branches/worktrees or push without separate authorization. Record the effective source SHA and run identity in existing evidence.

**I2 — Source guard contract.** Remove the false coupling between unrelated repository commits and the subset of effective inputs **only after I1 passes**. Keep checks for material changes in effective source, configuration and migrations; test additions and removals as well as edits. A clean checkout alone does not prove that files never changed during a long-running test, and Gradle's input tracking alone does not prove immutability within an executing task. Avoid manually updating several overlapping path registries.

### Phase II — declarations instead of duplicate inventories

**II1 — Scenario manifests.** The risk-command and resting-buy test topology becomes a declarative composition of Kubernetes resources, with Kustomize defining the resources included in each scenario and their stable patches. Capture a before/after manifest contract including IDs, images, RBAC, NetworkPolicy, restart limits and scheduling, and reject missing/unexpected resources; preserve the explicit retirement of legacy Market Data components.

**II2 — Runtime identity transformation.** Use Kustomize-native namespace/labels/images/patches for transformations they can accurately represent; use the existing kubectl invocation seam and minimal run-data injection only for dynamic values not expressible in immutable manifests. Require the original UID from creation, per-run labels, exact resource ownership, and no adoption or cleanup of an unowned cluster. Do not alter credential generation or weaken secret handling.

**II3 — Input provenance consolidation.** For each CDC, Kubernetes runtime/verifier and Native analysis consumer, document its authoritative source and distinguish runtime inputs from verification-only inputs. Prefer existing Gradle metadata, Git revision and compilation artifacts before hashing a separately enumerated filesystem tree. Keep a minimal scoped fingerprint when needed for mutable WIP/artifact identity. Do not introduce a shared generic hashing platform.

### Phase III — mainstream tooling first

**III1 — Native diagnostics.** Keep the already-pinned LLVM clang-tidy and multi-TU runner; compare native structured export (such as export-fixes) against current warning diagnostics, policy and coverage. Retire custom stdout parser if and only if all relevant translation units, enabled checks, diagnostic identities and tool failures are equally visible. Do not assume the pinned LLVM version emits native SARIF until verified. Keep a small coverage assertion only where native output cannot establish coverage.

**III2 — Platform/runtime diagnostics.** Prefer kubectl get/describe/logs/wait, Kubernetes status/events, existing host/CI artifacts and supported metrics. Evaluate static memory estimates independently of run-owned runtime memory/cgroup assertions. If platform utilities do not capture cgroup peaks, OOM history or owner identity with sufficient precision, preserve the corresponding minimal assertion instead of substituting kubectl top.

**III3 — Evidence structure.** Replace redundant hand-written parsers and success verdicts with executed JUnit assertions, JUnit XML, jq and existing JSON Schema validation where those can prove the same conditions. A schema validator cannot prove causal Kafka/PostgreSQL state transitions or monotonically completed offsets, so those domain oracles stay. Eliminate obsolete CLI/report surfaces only after checking all live consumers.

**III4 — Kafka transport feasibility.** First compare existing Kafka official CLI and run-owned Job stdout/exit code with the existing observer; only evaluate a pinned mainstream JSON CLI if it has measurable benefit. The candidate must preserve raw bytes, topic/partition/offset, headers, transactional visibility, session/barrier continuity, fault-time behavior, bounded resource and timeout behavior. If parity fails, retain the smallest existing stateful observer and record why no off-the-shelf CLI is equivalent. Do not create another bespoke Kafka service.

**III5 — Tool installation/cache.** Where the build already pins and verifies dependencies, consolidate version, checksum, acquisition and cleanup rather than preserving independent downloaders. Installation must still work offline where presently required, fail closed on corrupt/missing pins and preserve strict no-skips manifest validation.

### Cross-cutting decisions

- No changes to financial/business algorithms, schema ownership, protocol semantics or runtime ACK ordering are authorized by this tooling spec.
- No mandatory introduction of kcat, yq, Ajv or a new service. Existing capabilities have priority; additional dependencies require an executable parity proof, a pinned version and clear owner.
- Existing issue #285 and other open Local bootstrap/Unified Market Data work are **not** solved or bypassed by tooling refactoring.
- Workflow configuration is orchestration only; semantic verification belongs in tests or native tool outcomes. Preserve current CI job triggers, analyses and critical checks.
- Prefer deleting replaced code and dead tests only after demonstrating equivalent behavior through the owning seam. Retired implementation-detail tests may go away only when their contract remains exercised.
- Implementation follows the already agreed ordered ticket graph: baseline → I1 → I2; baseline/I1 → II1 → II2; I2/II2 → II3; then tooling candidates with their stated prerequisites; finally cross-cutting acceptance. Independent items may be explored in parallel only in previously authorized isolated environments, with serial integration and no WIP overwrite.

## Testing Decisions

**Behavioral acceptance rather than structural snapshots.** Compare actual commands, return codes, emitted tool-generated evidence, manifest render output, live resource ownership and domain state changes. Test against the highest existing interface, not a new mirror of the implementation. A successful output is insufficient if the old negative case no longer fails.

1. **Source/CDC:** Pin a test revision and show an unrelated commit in another existing worktree does not change its HEAD or invalidate effective-input validation. Inject edits/additions/deletions in effective source or configuration in an isolated fixture and require rejection. Run the complete currently selected CDC test suite (at the audited baseline, twelve cases), including real Risk/Account/Market Data failure/recovery, ACK and WAL oracles. Verify source change mid-run still rejects certifiable results.
2. **Gradle input ownership:** Existing Java test and static-analysis task inputs track added/removed sources, Flyway locations, relevant Gradle configuration, connector settings and generated code. A missing input does not pass because the custom inventory has been removed. Verify ordinary Gradle tasks without adding redundant verdict parsers.
3. **Kubernetes render and authorization:** For each scenario, render before/after independently; diff normalized complete resource identities, metadata, network restrictions, role subjects, images, startup/readiness probes, migration jobs and relevant policies. Reject unexpected legacy or missing required resources. Run the existing manifest schema and policy checks and negative ownership/cleanup tests.
4. **Runtime/Kubernetes:** Execute only against run-owned disposable infrastructure, preserving negative isolation for foreign namespace UID/Pod incarnation, missing credentials and incomplete migrations. Observe actual JDBC, Kafka, FIX and gRPC assertions; retain memory/OOM and resource lifecycle tests wherever they are required by current Local certification.
5. **Native:** Compare fixed compiler/configuration and clang-tidy versions across old/new implementations. Verify a diagnostic-bearing input and missing/unscanned TU cause the correct outcome; compare all messages/locations/checks and confirm warnings remain advisory or blocking exactly as existing policy specifies.
6. **Evidence:** For each retained evidence schema and consuming interface, prove valid reports accepted, missing/malformed/inconsistent evidence rejected, interrupted operations leave no success receipt, and original failure remains primary. Preserve audit-before-producer-send where currently needed.
7. **Kafka transport:** Side-by-side execution under a real disposable broker including retained history, multiple partitions, replay, pause/restart and leader failover. Compare record identities, exact physical offsets, headers, isolation/commit semantics, subscription/barrier continuity and timeout/error classification. A non-equivalent CLI results in a documented retain decision; this is acceptable and not counted as a failed ticket.
8. **Release:** Every affected JUnit/Gradle/CMake owner, staticAnalysis, manifestCheck, full Local verifyAll and relevant Hosted CI must pass on one fixed revision with successfully verified run-owned cleanup. If unrelated open work blocks full Local, report PARTIAL/BLOCKED—do not skip or narrow existing tests. Independent Standards and Spec reviews must both pass, with one retro per ticket.

**Before deleting any helper**, maintain a consumer/output/oracle matrix; compare the original and replacement on at least one representative success and one consequential negative case. No change may disable tests, suppress CI failures, silently omit source files or rely on future background work for completion.

## Out of Scope

- New trading functionality, changes in Matching command admission, Atomic Matching Publication, committed recovery boundaries or Downstream Convergence semantics.
- A new all-purpose Java/Python framework for command execution, digesting, Kubernetes or Kafka verification.
- A broad rewrite of Flyway roles, PostgreSQL schema, service implementation or cluster provisioning unrelated to an explicitly equivalent tooling replacement.
- Re-creating historical Market Data Projection/Redis/second-topic behavior that existing accepted ADRs retired.
- Supporting Staging or Production rollout, provisioning secrets, editing existing canonical clusters/registries, or opening/removing branches/worktrees.
- Waiving static analysis, changing CI scope to remove failures, ignoring source/input drift, or counting previously passing reports as current execution evidence.
- Guaranteeing that every custom domain oracle can be replaced by a general CLI; feasibility is deliberately resolved by an explicit equivalence test.

## Further Notes

- **Accepted decisions:** ADR-0020 (native verification gates and executed assertions), ADR-0011 (Local certification versus promotion), ADR-0019 (PostgreSQL bootstrap and separate owner roles), ADR-0015/0018 (current Unified Market Data topology). This spec does not supersede their safety or acceptance boundaries.
- **Source of reasoning:** the preceding source-identity/tools industry audit and ordered standard-first implementation sequence are available as uncommitted repository-local Markdown documents. Their paths, line numbers and tool availability observations are historical research snapshots and do not substitute for fresh implementation evidence.
- **Primary upstream references:** [Git worktree](https://git-scm.com/docs/git-worktree); [Gradle incremental build](https://docs.gradle.org/current/userguide/incremental_build.html); [GitHub GITHUB_SHA](https://docs.github.com/en/actions/reference/workflows-and-actions/variables); [Kubernetes Kustomize](https://kubernetes.io/docs/tasks/manage-kubernetes-objects/kustomization/); [kubectl wait](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_wait/); [Testcontainers](https://java.testcontainers.org/test_framework_integration/junit_5/); [LLVM clang-tidy](https://clang.llvm.org/extra/clang-tidy/); [Flyway migrate](https://documentation.red-gate.com/flyway/reference/commands/migrate); [kcat](https://github.com/edenhill/kcat); [jq](https://jqlang.org/manual/).
- **Ticket decomposition:** no ambiguous cross-cutting mega-ticket; issue blockers follow S0, I1, I2, II1, II2, II3, III1–III5 and F1, with independent per-ticket evidence and explicit retention decisions. /to-tickets is the next skill after publication.
- **Publication is not implementation approval:** GitHub spec/ready-for-agent indicates the requirements are sufficiently explicit for ticket decomposition, not that a CI run has passed, an integration branch is approved, or any deletion is safe without implementation-level evidence.
