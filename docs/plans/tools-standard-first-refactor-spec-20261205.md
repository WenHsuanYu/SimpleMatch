# Standard-first verification tooling

Use native tooling at the decisive behavior seam. Preserve current source identity, business, security and ownership oracles without adding redundant infrastructure. Owning work and acceptance: [#300](https://github.com/WenHsuanYu/SimpleMatch/issues/300).

## Tooling policy

Use Git, Gradle, JUnit, Testcontainers, Kubernetes/Kustomize/kubectl, Flyway and LLVM at their owning seams; preserve exact source identity and run ownership. Use a separately approved dependency only when executable equivalence demonstrates a net benefit.

### Definition of simplicity

Prefer no project-specific code; otherwise thin orchestration or the smallest necessary domain oracle. Do not migrate complexity into YAML, shell, jq expressions or a new DSL.


## Implementation Decisions

### Existing seams and ownership

Use the **highest existing behavior seam**, not custom assertions about private helper methods:

- **Source/CDC seam:** the existing Gradle-run JUnit CDC integration owner operating on real PostgreSQL, Kafka and Connect, with the owning evidence and source-change negative cases. Git provenance and effective-input validation are separate concerns.
- **Kubernetes seam:** render the selected declarative scenario, validate strict schema and security policy, then exercise only run-owned scenario resources and external JDBC/Kafka/FIX/gRPC behavior in the existing JUnit Kubernetes owner.
- **Native seam:** the existing CMake/CTest compilation/test path and pinned clang-tidy analysis of the compilation database; rely on tool-generated diagnostics and actual execution results.
- **Evidence seam:** existing JUnit assertions and structured test/artifact outputs, with CLI structural validators only when they independently reject malformed evidence.
- **Business semantics seam:** authenticated PostgreSQL/Flyway, raw Kafka observation and matching/market-data recovery tests must remain capable of demonstrating exactly their existing guarantees.
Do **not** add a generic framework/interface for invoking tools. Create an adapter only when there are genuinely multiple implementations of a necessary dependency. Where the original tool is the correct owner of behavior, invoke it directly.

### Phase I — isolate and simplify source consistency

**I1 — Controlled verification checkout.** Before changing guards, define and test a workflow using an existing authorized, nonshared and fixed-revision validation checkout or the ordinary Hosted CI checkout. Never adopt an agent's active worktree. Independent worktree HEAD/index/working files do not imply independent containers, ports, namespaces or registries: keep external resources run-owned and enforce original-instance cleanup authority. Do not create additional branches/worktrees or push without separate authorization. Record the effective source SHA and run identity in existing evidence.

**I2 — Source guard contract.** Remove the false coupling between unrelated repository commits and the subset of effective inputs **only after I1 passes**. Keep checks for material changes in effective source, configuration and migrations; test additions and removals as well as edits. A clean checkout alone does not prove that files never changed during a long-running test, and Gradle's input tracking alone does not prove immutability within an executing task. Avoid manually updating several overlapping path registries.

### Phase II — declarations instead of duplicate inventories

**II1 — Scenario manifests.** The risk-command and backend-acceptance test topology becomes a declarative composition of Kubernetes resources, with Kustomize defining the resources included in each scenario and their stable patches. Capture a before/after manifest contract including IDs, images, RBAC, NetworkPolicy, restart limits and scheduling, and reject missing/unexpected resources; preserve the explicit retirement of legacy Market Data components.

**II2 — Runtime identity transformation.** Use Kustomize-native namespace/labels/images/patches for transformations they can accurately represent; use the existing kubectl invocation seam and minimal run-data injection only for dynamic values not expressible in immutable manifests. Require the original UID from creation, per-run labels, exact resource ownership, and no adoption or cleanup of an unowned cluster. Do not alter credential generation or weaken secret handling.

**II3 — Input provenance consolidation.** For each CDC, Kubernetes runtime/verifier and Native analysis consumer, document its authoritative source and distinguish runtime inputs from verification-only inputs. Prefer existing Gradle metadata, Git revision and compilation artifacts before hashing a separately enumerated filesystem tree. Keep a minimal scoped fingerprint when needed for mutable WIP/artifact identity. Do not introduce a shared generic hashing platform.

### Phase III — mainstream tooling first

**III1 — Native diagnostics.** Keep the already-pinned LLVM clang-tidy and multi-TU runner; compare native structured export (such as export-fixes) against current warning diagnostics, policy and coverage. Retire custom stdout parser if and only if all relevant translation units, enabled checks, diagnostic identities and tool failures are equally visible. Do not assume the pinned LLVM version emits native SARIF until verified. Keep a small coverage assertion only where native output cannot establish coverage.

**III2 — Diagnostics.** Prefer native kubectl status/events/logs/wait and existing platform metrics. Diagnostics do not decide business acceptance; no mandatory memory/OOM inventory.

**III3 — Evidence structure.** Replace redundant hand-written parsers and success verdicts with executed JUnit assertions, JUnit XML, jq and existing JSON Schema validation where those can prove the same conditions. A schema validator cannot prove causal Kafka/PostgreSQL state transitions or monotonically completed offsets, so those domain oracles stay. Eliminate obsolete CLI/report surfaces only after checking all live consumers.

**III4 — Kafka transport feasibility.** First compare existing Kafka official CLI and run-owned Job stdout/exit code with the existing observer; only evaluate a pinned mainstream JSON CLI if it has measurable benefit. The candidate must preserve raw bytes, topic/partition/offset, headers, transactional visibility, session/barrier continuity, fault-time behavior, bounded resource and timeout behavior. If parity fails, retain the smallest existing stateful observer and record why no off-the-shelf CLI is equivalent. Do not create another bespoke Kafka service.

**III5 — Tool installation/cache.** Where the build already pins and verifies dependencies, consolidate version, checksum, acquisition and cleanup rather than preserving independent downloaders. Installation must still work offline where presently required, fail closed on corrupt/missing pins and preserve strict no-skips manifest validation.

### Cross-cutting decisions

- No changes to financial/business algorithms, schema ownership, protocol semantics or runtime ACK ordering are authorized by this tooling spec.
- No mandatory introduction of kcat, yq, Ajv or a new service. Existing capabilities have priority; additional dependencies require an executable parity proof, a pinned version and clear owner.
- Workflow configuration is orchestration only; semantic verification belongs in tests or native tool outcomes. Preserve current CI job triggers, analyses and critical checks.
- Prefer deleting replaced code and dead tests only after demonstrating equivalent behavior through the owning seam. Retired implementation-detail tests may go away only when their contract remains exercised.

## Testing Decisions

**Behavioral acceptance rather than structural snapshots.** Compare actual commands, return codes, emitted tool-generated evidence, manifest render output, live resource ownership and domain state changes. Test against the highest existing interface, not a new mirror of the implementation. A successful output is insufficient if the old negative case no longer fails.

1. **Source/CDC:** Preserve real Risk/Account CDC, ACK/WAL, failure/recovery and source identity oracles at the owning seam.
2. **Gradle input ownership:** Existing Java test and static-analysis task inputs track added/removed sources, Flyway locations, relevant Gradle configuration, connector settings and generated code. A missing input does not pass because the custom inventory has been removed. Verify ordinary Gradle tasks without adding redundant verdict parsers.
3. **Kubernetes render and authorization:** For each scenario, render before/after independently; diff normalized complete resource identities, metadata, network restrictions, role subjects, images, startup/readiness probes, migration jobs and relevant policies. Reject unexpected legacy or missing required resources. Run the existing manifest schema and policy checks and negative ownership/cleanup tests.
4. **Runtime/Kubernetes:** Execute only against an authorized isolated environment, preserving negative isolation for foreign namespace UID/Pod incarnation, missing credentials and incomplete migrations. Observe actual JDBC, Kafka, FIX and gRPC assertions and required resource lifecycle outcomes.
5. **Native:** Compare fixed compiler/configuration and clang-tidy versions across old/new implementations. Verify a diagnostic-bearing input and missing/unscanned TU cause the correct outcome; compare all messages/locations/checks and confirm warnings remain advisory or blocking exactly as existing policy specifies.
6. **Evidence:** Native command outcomes and executed assertions decide acceptance; preserve causal domain observations and failure propagation without extra receipts.
7. **Kafka transport:** Side-by-side execution under a real disposable broker including retained history, multiple partitions, replay, pause/restart and leader failover. Compare record identities, exact physical offsets, headers, isolation/commit semantics, subscription/barrier continuity and timeout/error classification. A non-equivalent CLI results in a documented retain decision; this is acceptable and not counted as a failed ticket.
8. **Acceptance:** Execute the applicable JUnit/Gradle/CMake owners, static analysis and deployed assertions at the required L0–L3 level with source-aligned evidence and exact cleanup. The optional aggregate remains unfiltered; never infer Hosted success from Local results. Independent Standards and Spec reviews remain required.

Before deletion, confirm remaining consumers and decisive contract coverage. No CI scope weakening or suppression of failures.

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
- **Primary upstream references:** [Git worktree](https://git-scm.com/docs/git-worktree); [Gradle incremental build](https://docs.gradle.org/current/userguide/incremental_build.html); [GitHub GITHUB_SHA](https://docs.github.com/en/actions/reference/workflows-and-actions/variables); [Kubernetes Kustomize](https://kubernetes.io/docs/tasks/manage-kubernetes-objects/kustomization/); [kubectl wait](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_wait/); [Testcontainers](https://java.testcontainers.org/test_framework_integration/junit_5/); [LLVM clang-tidy](https://clang.llvm.org/extra/clang-tidy/); [Flyway migrate](https://documentation.red-gate.com/flyway/reference/commands/migrate); [kcat](https://github.com/edenhill/kcat); [jq](https://jqlang.org/manual/).
