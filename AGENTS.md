# SimpleMatch Repo Instructions

These instructions apply to the whole repository.

## Layer 1: Non-negotiable guardrails

- Before any change, read the [development workflow](docs/development/development-workflow.md).
  Apply the steps and checks for the type of change.
- Write acceptance criteria first. Then choose the smallest safe slice.
- **Subtractive design.** Delete unnecessary requirements, abstractions, code and tests.
  If deletion preserves current contracts, do not replace it with another implementation.
  Avoid over-design, over-engineering and over-testing; prefer native tools, direct implementations
  and the decisive regression seam. Preserve correctness, safety and required performance.
- **Pre-release development.** Apply [ADR-0007](docs/adr/0007-retire-pre-release-compatibility.md).
  Design for the final current contracts, not historical source, wire, schema or telemetry
  compatibility. Change all active callers together and retire obsolete paths and migration tests.
  This does not authorize resetting active recovery state or deleting unowned resources.
- Keep code, tests, documentation, the owning GitHub Issue, and configuration aligned in the same change.
- Do not widen scope without a concrete reason.
- For every code change, identify applicable design smells before editing. Review them again in the final diff.
  Report unresolved design risks.
- **Incremental cleanup.** When you fix a bug or add a feature, inspect each existing file you modify.
  In each file, fix the clearest existing code smell that a small edit within that file can resolve without changing behavior.
  Verify the cleanup with the requested change. If a file has no suitable cleanup, continue with the requested change.
- Follow the [test lifecycle rules](docs/development/development-workflow.md#test-lifecycle)
  for temporary verification tools and when you add, keep, or retire a regression test.
- Verification uses native tool outcomes and executed assertions. Retire existing and avoid new
  verification-generated JSON files, including temporary diagnostics, fixtures and handoffs,
  unless the owner explicitly agrees to their necessity. A consumer alone is not justification.
  Diagnose failures at the owning code or design seam; do not add a parallel verdict.
- Observability is diagnostic only. Prometheus, Collector, Grafana and Tempo availability must
  not determine trading admission, data integrity, projection behavior or business acceptance.
- Follow the [documentation policy](docs/development/development-workflow.md#6-keep-documentation-in-sync).
  Record changes in compliant Git commits and milestone acceptance on the owning Issue,
  not in repository history logs or per-run Issue comments.
- Test SimpleMatch's behavior and integration at the highest decisive public seam.
  Trust mature infrastructure's normal supported contracts; do not build
  mandatory tests for its internal mechanics or hypothetical faults outside
  the current Local failure model. Preserve independent domain correctness,
  security and intentional fault/recovery oracles.
- For local resource cleanup, follow the [resource lifecycle rules](docs/operations/local-resource-lifecycle.md#1-cleanup-ownership-and-ordering).
  Verify ownership and authorization before cleanup. Use exact identities for manual removal.
  Prefer native kubelet image GC; use `scripts/simplematch-clean-local-disk.sh` only for authorized exceptional cluster-wide CRI pruning under the documented ownership and namespace/PV checks.
  Keep daemon-wide Docker prune, broad selectors outside that workflow, and direct containerd snapshot deletion out of agent cleanup.
  Do not remove historical registry resources; registry manifest deletion and actual garbage collection require separate explicit approval.
- For Kafka-backed project verification, follow the
  [Kafka verification diagnostics](docs/agents/kafka-verification-diagnostics.md)
  before launching the run.
- Before a deployment test applies resources or injects a fault, follow the
  [preflight for the selected runtime](docs/development/development-workflow.md#deployment-tests).
  [Diagnose deployment-test failures](docs/development/development-workflow.md#deployment-test-failures).
- Apply the owner-approved [L0–L3 Spec acceptance policy](docs/verification/local-production-like-certification.md#spec-level-acceptance-policy).
  Accept implementation tickets at their decisive seams; accept each Spec after its complete
  backend deployment and required business evidence. Reuse attributable evidence and isolate
  the required initial state. Select the required native verification entry points
  for each ticket or Spec. Fresh Kind and universal cold builds are not mandatory.
  All Local verification uses normal image build caches.
  Diagnose exceptional build/cache failures with native build-tool options.
- Follow the [Local lifecycle](docs/development/development-workflow.md#incremental-local-kubernetes-development).
  Reuse only an explicitly authorized development environment; do not adopt
  failed runs or reset authoritative recovery state. Diagnose resource
  ownership before changing host limits.
  Use the operator-authorized `simplematch-local` cluster. Fresh-state
  verification owns a new scenario namespace,
  not existing developer data. Only Hosted verification owns cluster creation
  and deletion; Local operators bootstrap infrastructure separately.
- For current CDC transport and publication contracts, run `./gradlew verifyOutboxPublicationAndRecovery`.
  Report results within the scope of the [CDC verification guide](docs/verification/cdc-publication-verification.md#evidence-layers).
- For #315, remove custom implementation added under `tools/` since the issue began,
  including code in already committed changes. Replace its duties with native,
  maintained facilities such as Kubernetes/kubectl, Kafka CLI, PostgreSQL/psql,
  Gradle and CTest, rather than relocating it to other custom tools or wrappers.
  Preserve independent correctness and fail-closed acceptance criteria; when native
  facilities cannot prove a contract, record an explicit blocker instead of keeping
  the new custom verifier or silently removing the assertion. Do not remove unrelated
  pre-existing tests or code. Follow the
  [Local safety specification](docs/plans/matching-local-safety-and-verification.md).
- Apply [PostgreSQL schema changes](docs/development/development-workflow.md#postgresql-migration-conventions)
  through versioned Flyway migrations with the native Flyway Gradle plugin.
  During exploration keep one complete V1 per owner including runtime grants;
  consolidate only for disposable databases, never rewrite durable history.
- For Native C++ changes, follow [Native static analysis](docs/reference/native-static-analysis.md).
  Review ownership, protocol behavior, and hot-path costs.
- **Clang-tidy findings.** Treat warnings, especially every `readability-function-size` threshold,
  as design feedback. Analyze architecture, then module boundaries, then functions before choosing
  a fix. Obtain an independent peer review of cross-module or architectural changes before
  finalizing the implementation plan; preserve the analyzer and domain verification contracts.
- For dependency lock issues, use [`--update-locks`](docs/development/dependencies.md#updating-dependency-locks) for the affected dependencies.
  Treat catalog or BOM version changes as separate dependency changes.
- For static-analysis findings, rule or severity changes, custom lint rules, and suppressions,
  follow the [static-analysis change policy](docs/agents/static-analysis-changes.md)
  before editing the source or analyzer configuration.

## Skill routing

Select only the skills needed for the task from the current session's skill list.
Read each selected `SKILL.md` before use. Follow its invocation conditions, including any requirement for explicit user selection.
Apply each skill within the repository rules and the scope the user authorized for this task.
Follow the development workflow if no applicable skill is available or permitted.

## Task-specific references

- For GitHub Issue creation, status changes or work tracking, use the
  [issue tracker guide](docs/agents/issue-tracker.md).
- For Issue triage, use the [triage label mapping](docs/agents/triage-labels.md).
- For domain vocabulary, bounded-context changes or ADR decisions, use the
  [domain docs guide](docs/agents/domain.md).
- For changes crossing service, messaging or deployment boundaries, evaluate the
  cloud design patterns in the [development workflow](docs/development/development-workflow.md#cloud-design-pattern-checklist)
  before coding.

## Commit message conventions

- Commit a meaningful, coherent, verified change with an identifiable behavior,
  safety, architectural, or maintenance outcome, not a trivial checkpoint merely to
  satisfy an artificial size limit. Keep ordinary commits at **500 changed lines or
  fewer** (additions plus deletions); split larger work by behavior and dependencies,
  never by arbitrary line ranges. Inspect the exact staged scope and do not mix
  unrelated work. A specifically authorized history squash may exceed this limit.
- Preserve unfinished work as explicitly identified checkpoints when the user requests WIP
  commits; report missing verification without claiming acceptance. Push only when authorized.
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

## Kubernetes / kind image transport

- For Local Kubernetes verification, select AMD64 at native build/pull/export and use
  the fixed verification-local tag without an OS lease. Operators must serialize
  verification runs sharing a Docker daemon. Trust native import and actual workload
  readiness, Job completion and domain assertions. Do not add image execution
  probe Pods or repeat OCI, runtime platform or image-ID verification.
  Follow [kind image execution and recovery](docs/operations/local-resource-lifecycle.md#kind-worker-image-execution-and-recovery).
- Obtain explicit authorization from the workstation owner before you delete or rebuild the canonical kind cluster.
