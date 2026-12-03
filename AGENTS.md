# SimpleMatch Repo Instructions

These instructions apply to the whole repository.

## Layer 1: Non-negotiable guardrails

- Before any change, read the [development workflow](docs/development/development-workflow.md).
  Apply the steps and checks for the type of change.
- Write acceptance criteria first. Then choose the smallest safe slice.
- Keep code, tests, documentation, the owning GitHub Issue, and configuration aligned in the same change. Use `tasks.md` only for historical
  navigation.
- Do not widen scope without a concrete reason.
- For every code change, identify applicable design smells before editing. Review them again in the final diff.
  Report unresolved design risks.
- **Incremental cleanup.** When you fix a bug or add a feature, inspect each existing file you modify.
  In each file, fix the clearest existing code smell that a small edit within that file can resolve without changing behavior.
  Verify the cleanup with the requested change. If a file has no suitable cleanup, continue with the requested change.
- Follow the [test lifecycle rules](docs/development/development-workflow.md#test-lifecycle)
  for temporary verification tools and when you add, keep, or retire a regression test.
- For local resource cleanup, follow the [resource lifecycle rules](docs/operations/local-registry-resource-lifecycle.md#1-cleanup-ownership-and-ordering).
  Verify ownership and authorization before cleanup. Use exact identities for manual removal.
  Use `scripts/simplematch-clean-local-disk.sh` for routine cluster-wide CRI pruning under the documented ownership and namespace/PV checks.
  Keep daemon-wide Docker prune, broad selectors outside that workflow, and direct containerd snapshot deletion out of agent cleanup.
  Get separate explicit approval for registry manifest deletion and actual garbage collection.
- For every project verification involving Kafka, first preserve existing
  options with `export KAFKA_OPTS="${KAFKA_OPTS:-} -XX:NativeMemoryTracking=summary"`
  in the invoking shell. The default expansion also works when the shell
  enables `set -u` and `KAFKA_OPTS` was previously unset.
  A host export does not propagate into Pods. Local Kafka broker and critical Connect
  verification containers do not require NMT or jcmd. Local memory acceptance still requires
  run-owned RSS, cgroup current/peak/limits/OOM and resource-limit evidence, failing closed
  on missing or inconsistent core metrics. Host-side NMT is a separate diagnostic.
- Before a deployment test applies resources or injects a fault, follow the
  [preflight for the selected runtime](docs/development/development-workflow.md#deployment-tests).
  [Record each deployment-test failure](docs/development/development-workflow.md#deployment-test-failures) before you close the run.
- For complete local acceptance, run `./gradlew verifyAll` as specified in the
  [certification runbook](docs/verification/local-production-like-certification.md#complete-local-verification).
  Report a complete-local PASS only after the task succeeds with current run evidence and successful cleanup.
- For current CDC transport and publication contracts, run `./gradlew verifyCdc`.
  Report results within the scope of the [CDC verification guide](docs/verification/cdc-publication-verification.md#evidence-layers).
- Apply [PostgreSQL schema changes](docs/development/development-workflow.md#postgresql-migration-conventions)
  through versioned Flyway migrations with `simplematch.flyway-service`.
- For Native C++ changes, follow [Native static analysis](docs/reference/native-static-analysis.md).
  Review ownership, protocol behavior, and hot-path costs.
- For dependency lock issues, use [`--update-locks`](docs/development/dependencies.md#updating-dependency-locks) for the affected dependencies.
  Treat catalog or BOM version changes as separate dependency changes.
- Checkstyle, PMD and clang-tidy rules are not frozen. Obtain explicit authorization from the responsible
  human developer for each proposed rule, setting, scope or severity change before editing; follow the
  [PMD quality policy](docs/reference/pmd-quality-policy.md) and [Native static analysis](docs/reference/native-static-analysis.md).
  Record the approval, rationale and positive/negative validation in the owning Issue or ADR.
  Preserve existing required gates and coverage; never change a rule merely to make a failing build pass.
- Turn confirmed, mechanically detectable anti-patterns and deprecated APIs into explicitly authorized,
  project-wide custom linter rules (Checkstyle, PMD, clang-tidy or ast-grep, as appropriate). Use existing
  checks where sufficient; test rejected and permitted examples, scan applicable handwritten sources,
  wire blocking CI checks for the existing CI analyzers, and keep ast-grep as an explicit,
  local-only check (not a dependency of CI `staticAnalysis` or `verifyAll`). Document coverage
  limits. Use behavioral tests for semantic invariants
  that static analysis cannot reliably prove.
- Resolve static-analysis findings in source when feasible. Verify the fix with tests.
  Use `@SuppressWarnings` only when no viable source fix exists and the user explicitly approves it.
  Limit the annotation to the affected code and record the reason locally.

## Layer 2: Default development workflow

The development workflow defines the sequence for design, implementation, validation, documentation, and review.
If a change crosses a service, messaging, or deployment boundary, evaluate the relevant cloud design patterns before coding.

## Layer 3: Skill routing

Select only the skills needed for the task from the current session's skill list.
Read each selected `SKILL.md` before use. Follow its invocation conditions, including any requirement for explicit user selection.
Apply each skill within the repository rules and the scope the user authorized for this task.
Follow the development workflow if no applicable skill is available or permitted.

## Agent skills

### Issue tracker

Track executable work and its status in GitHub Issues. See the [issue tracker guide](docs/agents/issue-tracker.md).

### Triage labels

Use the [triage label mapping](docs/agents/triage-labels.md) when classifying issues.

### Domain docs

One root context map describes the bounded contexts. See the [domain docs guide](docs/agents/domain.md) for terminology and ADRs.

## Commit message conventions

- Start the subject with a capitalized imperative verb. Limit the subject to 50 characters. Omit a final period.
- If the message has a body, separate it from the subject with a blank line.
  Wrap the body at 72 characters. Explain what changed and why.

## graphify

- Use graphify for broad architecture, cross-module flows, or impact analysis when the CLI and `graphify-out/graph.json` are usable.
  Verify relevant findings in current source and tests.
- For focused questions or when graphify is unavailable, inspect current source, tests, and configuration directly.
  Report graph limitations that affect the result.
- Refresh the graph after material changes to code structure or cross-file dependencies when the tool and task scope permit it.
  If a required refresh cannot run, report that the graph may be stale.

## Kubernetes / kind image runtime integrity

- Before deploying or certifying workloads that depend on pinned node-local helper images, verify execution on each eligible kind worker.
  Follow [kind worker image execution and recovery](docs/operations/local-registry-resource-lifecycle.md#kind-worker-image-execution-and-recovery).
- Obtain explicit authorization from the workstation owner before you delete or rebuild the canonical kind cluster.
