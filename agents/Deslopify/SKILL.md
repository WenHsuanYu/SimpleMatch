---
name: deslopify
description: Deslopify a codebase by surveying accidental complexity across modules and bounded contexts using DESIGN.md, then implement only findings explicitly selected by the user. Use for simplification surveys, another deslopify round, or selected deslopify follow-up work.
---

# Deslopify

Step back from the sequence of patches that produced the code. Read the system as a whole and find opportunities to remove accidental complexity while making its domain model, invariants, and ownership easier to understand. Simpler means less knowledge for callers, fewer independent states or paths to maintain, and clearer verification for the **same required guarantees**. A smaller line count alone is not evidence of improvement.

## Survey (default: read-only)

Use this branch for an open-ended simplification request, a named target, or "another round." Inspect and report; finish after the survey. Do not edit the checkout, create a report file, run modifying commands, or commit. The user chooses which findings to implement in a separate request.

### 1. Establish source identity and design authority

1. Identify the repository and the requested scope. Inspect the current checkout, short commit SHA, and tracked/untracked changes. By default, survey the **actual current working tree**, including relevant WIP, and disclose that it differs from HEAD. For a caller-specified commit, PR range, or revision, read that source without switching branches or replacing local work. State when history, remote source, or dependencies are unavailable; do not infer their content.
2. Read applicable `AGENTS.md` / `CLAUDE.md` instructions and **`DESIGN.md`** at repository and relevant subdirectory levels. Treat the latter as the primary authority for conceptual scope, bounded contexts, vocabulary, ownership, allowed dependencies, and architectural decisions. Read any design documents, ADRs, or context maps that `DESIGN.md` points to. When `DESIGN.md` is absent, consult the existing `CONTEXT.md`, `CONTEXT-MAP.md`, domain glossary, applicable ADRs, and source-level contracts; **name the missing authority in the report** and mark any boundary assumptions as unverified. Never invent a missing design specification.
3. Check relevant recent commits, reviews, known rejected proposals, and user-supplied decisions before resurfacing a finding. Do not equate recent churn with a defect; use it to select areas worth examining.

**Done when:** the inspected revision/worktree state, design sources, task scope, and known gaps are explicit.

### 2. Map the system, then inspect cohesive slices

1. Map bounded contexts and their owned invariants, public interfaces, adapters, persistence, messaging, configuration, and dependency directions from the **design and current source**. Identify interactions across contexts without collapsing their distinct domain languages or transaction owners.
2. For an open-ended survey, scan the cross-module dependency map before selecting the highest-signal two or three cohesive slices for deep inspection. A slice can be one domain operation, state machine, shared internal module, or cross-context interaction. For a named target, start there and trace its immediate consumers and producers. Expand only when evidence requires it. Record what was inspected and what remains outside the survey.
3. Read the entire relevant path: construction, normal flow, edge/failure paths, callers, tests, integration fixtures, configuration, and representative performance workloads. Contrast the current system with the design's intended ownership and behavior. Look for *patchwork* left by successive features: parallel state, defensive glue, compatibility paths without consumers, duplicated policy, and premature abstractions.
4. Apply the **deletion test** to every proposed removal or merge: what must callers learn or implement if this code disappears, and which concrete invariant or guarantee would break? Favor a deeper module with a narrower, stable interface only when it removes net complexity. Share implementations across contexts only for a genuinely shared invariant, never merely because two shapes look alike.

**Done when:** each candidate has been traced across its relevant callers, ownership boundaries, and observable verification surface; a repository-wide survey also states its depth and coverage limits.

### 3. Judge simplification by code role

These are investigation lenses, not a quota of findings:

- **Domain models and core algorithms:** Remove redundant state, derivable caches, inconsistent validation, overlapping branches, and impossible combinations. Prefer a single explicit invariant or state transition over multiple flags and synchronization routines. Preserve business meaning, asymptotic behavior, and error guarantees.
- **Bounded-context interfaces and adapters:** Find policy repeated across callers, leaky infrastructure details, unnecessary pass-through interfaces, and layers that require callers to reconstruct the same rules. Keep translation, authorization, transaction authority, and different context languages at their deliberate seams. Check public API and dependency compatibility before consolidating.
- **Persistence, concurrency, and event pipelines:** Examine duplicate orchestration, gratuitous retries, state mirrors, and fragmented ownership. Explicitly trace atomicity, idempotency, ordering, replay, fencing, cancellation, failure recovery, and acknowledgement boundaries. An apparently redundant guard may be essential for correctness; require a proof or regression oracle before recommending its removal.
- **Hot paths and resource lifetimes:** Look for unnecessary allocation, copying, sorting, locks, cache retention, repeated parsing, and resource ownership hops. Distinguish measured cost from speculation. Account for real workload distributions, memory bounds, concurrency, and cleanup.
- **Tests and fixtures:** Favor independent, externally observable oracles and concise scenario setup. Flag tests that mirror implementation literals, assert private buffers or incidental call sequences, duplicate higher-value coverage, or retain obsolete fixtures. Retain tests that uniquely prove failure handling, boundary contracts, or deterministic behavior even if they appear verbose.
- **Benchmarks:** Verify that fixtures exercise representative workloads and that setup, warmup, reset/reuse, and timed sections measure the claimed operation. Simplify machinery only when workload fidelity and comparability survive.
- **Build scripts, CI, generated code, and operational tooling:** Find obsolete indirection, repeated configuration, and wrappers that obscure the owning command or execution result. Preserve required quality gates, deterministic builds, diagnostics, identity checks, and safe cleanup. Treat generated code as an output of its source generator.

Ignore purely cosmetic edits already governed by formatters or linters unless they expose a material comprehension or maintenance cost. Distinguish essential protocol, security, and compatibility complexity from accidental complexity.

**Done when:** every recommended change identifies why its simplification is appropriate **for that code's role**, and which protection must remain intact.

### 4. Report findings in the conversation

Open with the inspected **short SHA**, branch or requested revision, working-tree status, exact modules/contexts covered, and the `DESIGN.md` (or fallback) authority. Organize by expected engineering value and review cost, separating straightforward internal simplifications and low-value test cleanup from representation, ownership, cross-context, public interface, or compatibility redesigns.

For **each** worthwhile finding, provide:

1. **Evidence:** exact file paths, line ranges, symbols, relevant callers, and applicable design rule or ADR; include commit/PR context when material.
2. **Friction:** the specific unnecessary state, branch, interface knowledge, dependency, duplication, cost, or verification burden and why it matters.
3. **Proposal:** the smallest coherent change and the simpler resulting mental model; identify any legitimate alternatives or rejected simplifications.
4. **Impact:** affected bounded contexts and changes to public APIs, binary/wire/schema formats, persistence, concurrency, behavior, performance, or compatibility. Say explicitly when no such impact is expected and what evidence supports that expectation.
5. **Proof:** the existing or proposed observable test, independent oracle, contract check, or reproducible benchmark that would distinguish a correct improvement. Label performance claims unmeasured until benchmarked.
6. **Status:** priority, confidence (`verified` / `reasoned` / `unverified`), dependencies, and whether a design/maintainer decision is required.

Report suspected correctness or security defects **separately** from simplification opportunities, with verified facts and remaining uncertainty clearly separated. Cite only inspected evidence. An empty or short findings list is valid; never manufacture work to fill a quota. End the survey with actionable choices and await the user's selection, leaving the working tree unchanged.

## Implement selected findings (explicit selection only)

1. Restate the selected findings, current source identity, review constraints, and acceptance criteria. Re-read the latest relevant `DESIGN.md`, repository instructions, ADRs, and current callers; an earlier survey can become stale. Preserve unrelated WIP and domain ownership. If a proposal changes an external contract or contradicts an ADR, surface the exact decision before applying it.
2. Implement the smallest coherent simplification for each selected item, removing the obsolete path instead of layering a new one over it. Preserve behavior and compatibility unless the user explicitly authorized a contract change. Use focused RED-to-GREEN regression coverage for behavior changes, and add tests only where an independent observable regression could escape existing coverage. Retire redundant tests and fixtures only after identifying the coverage they provided and confirming what remains.
3. Run the checks required by repository instructions, then targeted integration and contract tests for all touched context boundaries. When claiming performance or changing critical resource/hot-path behavior, measure comparable **before and after** workloads with fixed conditions and repeated runs; report measurement limits. Recheck the final diff for newly introduced abstraction or hidden coupling.
4. Report the resulting behavior, changed files, validation evidence, compatibility implications, and any unresolved risk. Make commits or PRs only when authorized and consistent with repository workflow; when committing, prefer one coherent, reviewable commit per selected finding.

**Done when:** each selected finding has an inspected final diff, preserved or explicitly changed contracts, applicable passing checks, and an evidence-backed disposition. Do not claim unrun verification or inferred performance gains.
