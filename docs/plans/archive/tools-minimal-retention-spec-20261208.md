# Spec: Minimal Necessary Tooling Across SimpleMatch

Owning specification issue: [#326](https://github.com/WenHsuanYu/SimpleMatch/issues/326).

Status: SPECIFICATION; implementation and full acceptance not certified.
Date: 2026-12-08 (Asia/Taipei).
Repository scope: all tracked files under tools/ and their callers in services, matching-engine, shared-java, build-logic, Gradle, CMake, CI, deploy, scripts, configuration and documentation.
Observed local source: master at dc3551fa60e57d3284966ff95ff3e6a40b511863. Other work already existed in the working tree; this specification does not authorize modifying it.

This is a **broader, follow-on specification** to [#300](https://github.com/WenHsuanYu/SimpleMatch/issues/300), not a replacement for its controlling decisions or an assertion that all closed tickets are integrated in the current source. Its remaining tasks must be reconciled against [#301–#314](https://github.com/WenHsuanYu/SimpleMatch/issues/300), the active [#315](https://github.com/WenHsuanYu/SimpleMatch/issues/315), and the canonical [Local safety/acceptance record](../matching-local-safety-and-verification.md). Existing issues remain the authority for their own status and requirements.

## Problem Statement

The project has accumulated overlapping platform wrappers, test harnesses, secondary inventories, custom parsers, generated evidence schemas and command adapters under tools/. Mature capabilities already exist in Gradle, JUnit, CMake/CTest, Git, Docker, kind, Kubernetes/Kustomize/kubectl, Testcontainers, Kafka CLI, PostgreSQL/psql, Flyway and clang-tidy. Parallel custom implementations duplicate configuration sources and make seemingly simple upgrades require synchronized changes across Java, Python, YAML, shell and CI.

The user's desired direction is **near-total retirement of custom tooling unless each retained behavior has a demonstrated necessity**. This is a deletion-oriented architecture change, not a request to relax acceptance or merely relocate the same machinery into a new directory or larger scripts.

Observed tracked baseline at the stated local HEAD: 378 files and 47,741 text lines across tools/ (including tests, samples, readmes and artifacts), of which 306 are Java and seven Gradle subprojects are included by settings.gradle.kts. The modules have active runtime, test, CI and deployment consumers. Those numbers are a size inventory only, not a promised deletion total.

There is also an **integration-state discrepancy**. GitHub #309 is CLOSED and documents retirement of the host-capacity sampler in commit 08552036, but the observed master HEAD does not contain that commit in its ancestry, and tools/ci/host_capacity.py plus its exclusive test still exist. Similar CLOSED statuses cannot be treated as code evidence without comparing exact commits and effective content. Work must start by reconciling tracker status, local ancestry, current files and published source, without resetting, cherry-picking, overwriting or redoing already finished work by guess.

The existing #300 program primarily covers verification tooling. This specification adds the cross-module retirement question for OCI import logic, the entire Kubernetes campaign lifecycle, Risk-to-Matching E2E interfaces, PostgreSQL bootstrap/migration and offline Market Reference delivery.

## Solution

Apply a strict retention hierarchy:

1. **L0 — native capability**: prefer the upstream tool's existing supported command, declarative resource, test task, artifact or schema; retain no project-specific wrapper when it proves the required behavior.
2. **L1 — minimal orchestration**: when required, retain only explicit arguments, run identity, bounded execution, failure propagation and exact cleanup authority. Gradle and CTest orchestrate; YAML declares resources, and no substantial algorithm lives in YAML/shell/jq.
3. **L2 — justified domain oracle**: retain the smallest independently testable assertion only for facts native tools cannot prove, such as exact Kafka record/transaction visibility, causally ordered recovery, PostgreSQL effective privileges, immutable trading artifact and cross-service durable outcomes.

For every proposed retirement, first demonstrate its actual callers, input and output, one successful example, one material negative example, and any important timing/identity edge cases. Then run the native candidate side-by-side using the same source and controlled environment. The final code and test diff must remove the old implementation and its exclusive fixtures, consumers, generated reports and documentation. A failed parity experiment produces an explicit RETAIN/BLOCKED decision and evidence, never a green gate obtained by dropping assertions.

The intended end state is a smaller set of **ownership-specific tests and business data builders**, not a generic testing framework. The physical tools/ folder need not become literally empty if its surviving code is a deep domain module with a short public interface and a demonstrated independent obligation.

### Authority and non-regression

- Retain the current mandatory scope of verifyAll, verifyCdc, verifyKubernetes, manifestCheck, verifyPostgres, Native CMake/CTest, staticAnalysis and relevant Hosted CI. Update task paths only when equivalent tests have moved; do not weaken filters, skip tests, suppress errors or reclassify blocking checks as advisory.
- A real Local 5-owner/5-partition run uses **one freshly created, isolated, run-owned kind cluster for the complete formal Gate campaign**. Do not create one cluster per Gate, reuse contaminated state as Fresh PASS, or operate on the canonical kind cluster/registry. Follow explicit run-owned UID and cleanup requirements.
- Preserve Kafka atomic publication, committed recovery boundary, source ACK-after-durable-commit, replay determinism, lease ownership, fencing, public FIX business semantics, database authority/least privilege, mandatory Market Reference identity and all previously required independent negative oracles.
- [#315](https://github.com/WenHsuanYu/SimpleMatch/issues/315) specifically requires retirement of custom tools code added since that issue began, using upstream facilities. If an upstream tool cannot prove a necessary #315 invariant, record an explicit BLOCKER. This broader simplification spec cannot authorize preserving those new tools or removing the invariant. Pre-existing unrelated tests must remain.
- Keep a single master worktree, preserve unrelated WIP, no new branch/worktree, no push unless separately authorized; no secret/.env/.scratch inspection or writes. Do not change production/canonical runtime resources.
- No generic replacement runner, manifest parser, Kafka HTTP service, provenance framework or CI report database may be introduced as a consequence of deletion.

## User Stories

1. As a maintainer, I want each custom tool to identify an independent necessary contract, so that code without a real owner can be deleted.
2. As a reviewer, I want file-level removal candidates and current consumers documented, so that deleting a module cannot quietly break a service or deployment.
3. As a developer, I want native Gradle/JUnit/CMake/CTest outcomes to remain authoritative, so that an extra success-verdict layer is unnecessary.
4. As a CI maintainer, I want advisory host diagnostics from supported commands, so that a private Python sampler and CSV protocol can be retired.
5. As a CI maintainer, I want missing and failing native diagnostics to remain observable, so that removing the sampler does not hide real failures.
6. As a Kubernetes maintainer, I want resource selection and stable transforms declared in Kustomize, so that Java does not hold a second resource inventory.
7. As a Kubernetes operator, I want an owned disposable cluster and exact create/cleanup identities, so that another cluster cannot be adopted or deleted.
8. As an image maintainer, I want Docker/kind/CRI to interpret OCI manifests, so that a home-grown OCI index/archive parser is unnecessary.
9. As a reviewer, I want actual running worker image identity and configuration proved, so that image-import success alone cannot certify the workload.
10. As a developer, I want source and build provenance captured by their owning tools, so that Git HEAD and manually enumerated hash scopes cannot drift.
11. As an auditor, I want effective input changes during a test to fail, so that an apparently stable revision cannot mask mutated source.
12. As a Native reviewer, I want clang-tidy's structured diagnostics and compilation database used directly, so that regex parsing of progress text is retired.
13. As a Native reviewer, I want every required translation unit and warning accounted for, so that native output format changes cannot hide analysis gaps.
14. As an operator, I want cgroup/RSS/OOM and Pod incarnation evidence from real observations, so that resource regression tests retain their meaning.
15. As an operator, I want optional static memory estimates deleted when they add no verdict value, so that maintenance does not center on a second capacity simulator.
16. As a verification owner, I want one Fresh kind campaign with ordered Gates, so that repeated environment setup does not distort acceptance or consume resources.
17. As a Matching operator, I want same-Pod SIGKILL recovery distinguished from controlled Pod handover, so that a superficial readiness check cannot certify fencing.
18. As a Kafka reviewer, I want the physical topic/partition/offset/key/bytes and read_committed visibility preserved, so that generic log text cannot replace record assertions.
19. As a Kafka reviewer, I want an executable experiment to test native Job/CLI observation, so that a long-lived HTTP observer remains only if actually necessary.
20. As a Risk maintainer, I want real admission and Matching Command behavior exercised with minimal adapters, so that multiple verifier CLIs do not become another service.
21. As a CDC reviewer, I want committed outbox state, WAL/connector and Kafka receipts independently correlated, so that native infrastructure success cannot masquerade as durable delivery.
22. As a database owner, I want Flyway to own migration/version/checksum, so that Java does not implement a second migration engine.
23. As a security reviewer, I want real migrator/runtime/CDC credentials and effective grants proven, so that Flyway success cannot conceal privilege drift.
24. As a database operator, I want bootstrap and publication provisioning declarative where possible, so that custom catalog/transaction wrappers are minimized.
25. As an operator, I want credentials never present in command arguments or diagnostic logs, so that SQL/CLI migration does not increase exposure.
26. As a Market Reference owner, I want official TWSE/TPEx input normalized deterministically, so that trading rules never depend on an ad hoc shell script.
27. As a Market Reference owner, I want immutable daily artifact bytes and SHA preserved, so that declarative delivery cannot silently change routing.
28. As a deployment maintainer, I want Kubernetes delivery declared outside the offline builder, so that business code does not generate Kubernetes YAML templates.
29. As a test owner, I want redundant recovery JSON parsers retired without losing durable semantic checks, so that evidence is smaller but still trustworthy.
30. As a release reviewer, I want a source-aligned gate matrix and documented blockers, so that partial completion is never misreported as complete acceptance.
31. As a maintainer, I want per-slice net deletion and dependency reduction measured, so that moving code into shell/YAML does not count as simplification.
32. As a reviewer, I want independent Standards and Spec review of each behavior slice, so that safe design and exact requirements are separately checked.
33. As a contributor, I want already completed #300 work reused without rewriting its history, so that new tickets address only remaining scope.
34. As an operator, I want all final evidence posted concisely to the owning GitHub Issues and temporary outputs removed only by safe ownership checks, so that local disk does not accumulate stale artifacts.

## Implementation Decisions

### Testing and implementation seams

Use the **highest existing public behavior seam**. For configuration and execution changes, use the same Gradle/JUnit or CMake/CTest entry point as current CI and compare outcomes plus negative failure cases. For Kubernetes, render the scenario and inspect independent API/Pod/CRI state; for CDC use real PostgreSQL, Kafka and Connect; for PostgreSQL use authenticated catalog/privilege and migration tests; for Market Reference use the public daily build and exact produced bytes. Avoid testing internal helper implementation details that are about to be deleted. No new seam is approved until an existing seam demonstrably cannot observe the required invariant.

Target responsibility assignments:

| Concern | Primary owner after refactor | Permissible project-specific remainder |
|---|---|---|
| Task graph, source inputs, unit/integration test execution | Gradle, JUnit; CMake/CTest for Native | Only genuine domain assertions |
| Git revision and source attribution | Git, CI checkout and Gradle task inputs | Exact mutable-effective-input guard when required |
| Resource composition, namespace and images | Kustomize overlays, native manifests | Dynamic run identity/credential values only where not declarative |
| Kind cluster, Pod/Job, logs, wait and cleanup | kind, kubectl, Docker/CRI | Run-owner/UID safety and causal domain assertions |
| OCI image import/config | Docker/kind/CRI or a pinned established OCI tool | Small negative identity assertion if upstream output is insufficient |
| Kafka metadata, offsets, records and transaction isolation | Official Kafka CLI/Admin, optionally a proven pinned mainstream CLI | Small source/transaction/domain oracle if parity fails |
| Database migration and history | Flyway and versioned SQL | Attested restricted-role and effective-privilege checks |
| Runtime/CD​​C bootstrap and publications | PostgreSQL roles/catalog, SQL, Flyway-owned versioned objects where appropriate | Minimal credential-safe one-shot provisioning and negative ACL oracle |
| Trading reference input and immutable artifact | Offline Market Reference domain module | Official source normalization, routing and checksum semantics |
| Quality analysis and diagnostics | clang-tidy, standard CI/logs, Kubernetes/CRI/cgroup | Exact coverage, memory/identity and business failure assertions |

The retirement decision uses four statuses: **DELETE** (no independent contract), **MIGRATE** (required behavior with a simpler owner), **RETAIN** (proven independent oracle), **BLOCKED** (not yet demonstrated equivalent; removal forbidden). A closed implementation issue is not itself an integration PASS.

### Priority sequence and executable acceptance

The following P0–P11 ordering is the user's accepted analysis order, but tickets must express real blocking edges and may use existing already-closed work. Each slice includes its present behavior, concrete deletion candidates, upstream replacement, consumers, negative proof and completion conditions. The code inventory appendix supplies file names; implementation decisions themselves are behavior-based.

#### P0 — Retire redundant Hosted host-capacity sampling

**Observed behavior:** A Python process samples Linux CPU, memory, network and disk, writes periodic CSV plus a separate stage/final report; a second Python file tests its format. Focused Business Kind CI starts/stops the sampler, finalizes a report and uploads its artifacts. These samples are advisory rather than the Kubernetes domain verdict.

**Replacement:** Existing CI step outcomes and bounded native Linux/Docker commands, plus actual Kubernetes resource/cgroup/OOM evidence. **Retire** the sampler, exclusive test, CSV/stage schema, report callers and upload references; keep actionable diagnostics on failure.

**Coupling:** focused business Kind workflow, local resource lifecycle workflow and CI documentation. **Proof:** healthy, missing Docker daemon, hung Docker command, disk/memory pressure and failed Gradle task retain useful diagnostics and exact fatal exit propagation.

**Status:** Existing #309 CLOSED with local implementation and review evidence, but commit 08552036 is not in observed master; files remain. First reconcile commit ancestry/current content. Do not repeat the ticket or mark P0 integrated from its tracker state alone.

#### P1 — Express both Kubernetes scenarios declaratively

**Observed behavior:** Java selects resources from an already rendered Kustomize tree, then rewrites namespace, labels, image and other fields. Separate scenarios risk maintaining two manifest inventories.

**Replacement:** Kustomize overlays/components, namespace/labels/images/patches and strict rendered-resource comparison. **Retire** Java resource-name filtering and generic JSON-tree rewriting where native transformations are equivalent.

**Coupling:** manifest validation, image build/load, Risk Command and Resting Buy Kubernetes tests, role subjects, NetworkPolicy, ServiceAccounts, secrets, resource UID and cleanup. **Proof:** before/after exact resource identity set and security/health configuration match; missing/foreign resources, unexpected legacy objects and invalid RoleBinding or NetworkPolicy must reject.

**Status:** Related #304, #305, #306 CLOSED; the observed source still has some former helper types, so scope reconciliation and actual final render parity are required before class-level deletion claims.

#### P2 — Consolidate source provenance and Native diagnostic ownership

**Observed behavior:** CDC and Kubernetes separately walk hand-maintained source scopes and recompute hashes; Native CI maintains a third source fingerprint and parses clang-tidy textual progress. Gradle/Git/compilation databases already describe much of the same input.

**Replacement:** Git/CI revision metadata, Gradle-declared task inputs and outputs, actual Docker image digest, Kustomize render and Native compile database; pinned LLVM clang-tidy/run-clang-tidy structured diagnostics. **Retire** redundant hash-path inventories, whole-repo HEAD mutex behavior, regex-only diagnostic parsers and generated success records when independently redundant.

**Coupling:** verifyCdc, source/image build receipt, Native advisory workflow, CI source/coverage rules. **Proof:** added, removed and edited *effective* inputs mid-run reject; unrelated changes do not fake a CDC error; missing translation unit, missing warning, wrong clang-tidy version and failed analyzer reject or report exactly per existing policy.

**Status:** #302/#303/#307 CLOSED but require source reconciliation; Native #308 OPEN. An isolated checkout is an existing authorized resource only; this specification does not authorize creating branches/worktrees.

#### P3 — Retire homemade OCI image index/archive interpretation

**Observed behavior:** Java interprets OCI index, manifest, config, archive and image attachment details to establish an imported image and matching runtime identity.

**Replacement:** Native Docker image inspect/save/load and kind image load, per-node CRI image inspection plus actual running Pod/container identity, or an already supported pinned OCI inspection tool only after parity.

**Retirement candidates:** OCI index parser, archive walker, attachment verifier, exclusive parser fixtures and duplicate test-only serializers. Keep source/image/run-owner mismatch checks where needed.

**Coupling:** Gradle image build receipts, kind worker image loading, workload deployment and tests, Docker/build image outputs and the pinned-node image execution runbook. **Proof:** multi-platform manifests, unexpected config, corrupt/missing digest, foreign image, worker mismatch, stale image and different actual runtime container identity reject; successful native load alone is insufficient.

**Status:** New work beyond #300. Run a bounded old/native comparison before deciding which implementation-specific tests can be removed.

#### P4 — Reduce Local memory and lifecycle estimation machinery

**Observed behavior:** Java performs static manifest memory estimates, Kubernetes quantity parsing and parallel live collection of Node, Pod, CRI, cgroup, RSS and OOM data. The static estimate is not necessarily an acceptance threshold.

**Replacement:** kubectl get/describe/events/logs, Node/Pod status, CRI and cgroup v2 metrics. **Retire** advisory static capacity simulations, duplicate inventory walkers and generated reports without downstream consumers. Retain minimal peak/RSS/OOM/incarnation proof for facts absent from kubectl top.

**Coupling:** Live Kubernetes acceptance, health/cleanup evidence, memory unit tests, Local cgroup policy and CI diagnostics. **Proof:** foreign Node/Pod UID, container restart, missing cgroup data, incorrect requests/limits, OOM kill, pressure and missing evidence fail closed; previous observed restart cannot be confused with current process.

**Status:** Existing #310 OPEN, blocked by its upstream declarative manifest work. Reuse it rather than opening a duplicate.

#### P5 — Consolidate exactly one Fresh Local campaign lifecycle

**Observed behavior:** Java verification context/workspace, Kind environment and scenario fixtures manage creation, preflight, image loading, diagnostics, stages and teardown; multiple focused tests can own separate environments and receipts.

**Replacement:** One explicit Gradle/JUnit formal campaign with exactly one newly created run-owned kind cluster, ordered run-internal phases and native kubectl/kind/Flyway/Kafka/psql operations. Stop immediately on an invalid prerequisite; never convert an incomplete stage to PASS or create a second cluster to continue a nominally Fresh run.

**Coupling:** canonical Local safety plan and #273/#267–#269, #285/#286, #315/#316–#318, mandatory verifyAll/manifest/Java/Native/CDC owners, the critical FIX session, five Owners and Unified Market Data. **Proof:** exact source/artifact identity, five partitions, RF3/minISR2, role bootstrap, correct security/startup, real transaction and negative gates, SIGKILL same-Pod UID/new container and process incarnation, lease/broker publication and replay, stage order and exact UID teardown; no canonical resources touched.

**Status:** Some Fresh-run evidence exists but #267 was observed failing under a real admission pause and later Gates remain blocked. Reconcile existing #315 implementation and do not duplicate its acceptance authority. #315's custom-tools retirement amendment is controlling.

#### P6 — Prove native Kafka observation parity and retire HTTP transport if possible

**Observed behavior:** An in-cluster warm Kafka observation session is exposed through custom HTTP endpoints for log ends, group commits, initial/close barriers and physical matching.events pages; the Kubernetes harness sends JSON requests and uses port forwards.

**Replacement:** First-party Kafka CLI/Admin and a run-owned short-lived Job/Pod whose exit status and structured stdout can be inspected with kubectl; consider an existing pinned mainstream JSON CLI only if it demonstrably reduces maintenance. **Retire** HTTP transport/server/DTO/parsing code only after full parity. A necessary independent domain byte/offset oracle may remain, subject to #315-specific stricter retirement scope.

**Coupling:** Kubernetes observer Pod manifest, Docker verifier image, Risk/Matching E2E module, Matching crash and five-Owner source completeness checks. **Proof:** exact raw key/value/header bytes, physical partition and offset, start/end boundaries, read_committed versus aborted visibility, low/high watermark, leader/retention changes, initial/close barrier ordering, session continuity, bounded failure and Kafka isolation.

**Status:** Existing #312 OPEN. A failed comparison is documented BLOCKED/RETAIN only where repository policy permits; never invent a replacement long-running observer service.

#### P7 — Reduce Risk-to-Matching E2E CLI and evidence interfaces

**Observed behavior:** The E2E module submits a real Risk request through gRPC, selects an eligible instrument and waits for a matching.commands Kafka record, while several observation/market-data/recovery CLIs have separate argument parsing, deadline handling and evidence output.

**Replacement:** Retain a small real-business verification owner and use existing Gradle/JUnit, Kafka/psql/kubectl and public gRPC/FIX test surfaces; **retire** redundant CLI mains, parallel record/JSON converters, duplicate deadline/error envelopes and evidence directories when they have no independent consumer.

**Coupling:** Dockerfile verifier distribution, Kubernetes helper Pod/Job commands, E2E tests and market-reference contract. **Proof:** Risk accepted/rejected identity, routed command partition, actual record bytes, duplicate and timeout behavior, observer recovery, no missing source event, exact failure propagation.

**Status:** New follow-on work; blocked by P6 transport decision and P5 campaign ownership where necessary. Preserve existing actual independent domain witness.

#### P8 — Make Flyway the sole migration execution engine

**Observed behavior:** A Java module wraps Flyway migrate/validate, checks migrator identity, verifies schema/catalog drift and computes per-service Runtime grants. It is consumed by the six service integration-test builds, dependency tests, Kubernetes harness and Docker Flyway runner.

**Replacement:** Existing Flyway service Gradle plugin/tasks and versioned owner SQL for migrations/privileges, with authenticated PostgreSQL negative checks as the retained oracle. **Retire** duplicate migration command dispatch/Java policy inventories and wrappers only after all callers migrate.

**Coupling:** all six Flyway owners, six service test fixtures, migrations/schema history, Docker runner image/entrypoint, Postgres bootstrap and CDC publication readiness. **Proof:** distinct migrator/runtime roles, no privileged fallback, exact schema history, checksum/validate failure, incomplete version, PUBLIC grants, definer/function/schema/sequence privileges, rollback/fail-closed and reentry semantics.

**Status:** New work. Do not presume Flyway native migrate/validate alone certifies effective grants. Existing restricted runtime identity is a mandatory contract.

#### P9 — Minimize PostgreSQL bootstrap and publication provisioning

**Observed behavior:** A privileged Java one-shot bootstrap provisions run-owned roles/schemas/passwords, verifies SCRAM and cluster identity, and installs/validates Risk/Account insert-only publications and CDC authentication. Catalog and rights are split among many classes.

**Replacement:** PostgreSQL role/catalog/SQL facilities with a small credential-safe attested bootstrap entry only where required. Use SQL definitions as authoritative policy, plus real authenticated negative ACL/readiness probes. **Retire** redundant catalog enumeration, helper classes and duplicated role/grant lists only after exact equivalence.

**Coupling:** P8, Docker Flyway runner, Risk/Account CDC Connect startup, all service test fixtures, local Fresh bootstrap, no shared slot resets, password/Secret injection. **Proof:** correct database/system_identifier, unknown owner and existing drift rejection, SCRAM/password handling without logging, full rollback and unsafe connection reuse refusal, distinct CDC logins, publication identity and insert-only semantics, SELECT grants, missing privilege startup rejection, no slot churn.

**Status:** New work, requires P8 to stabilize the owning migration policy. Run only on disposable databases; no shared/canonical role modifications.

#### P10 — Keep Market Reference domain logic; retire generated deployment wrappers

**Observed behavior:** An offline builder fetches or reads official TWSE/TPEx sources, validates date/content, normalizes eligible instruments, calculates Local five-Owner routing, builds immutable daily artifact and SHA, stages atomically and generates Kubernetes delivery fragments.

**Replacement:** Keep official-source normalization, business pricing/eligibility, stable routing, immutable artifact and checksum in a cohesive offline builder. Move Kubernetes delivery templates to Kustomize overlays and native ConfigMap/OCI data-image construction. **Retire** redundant small command/option helpers and YAML string generators only if actual code reduction is proven.

**Coupling:** shared market-reference contract, Risk/Matching startup validation, Local artifact identity, offline operations guide, Kubernetes manifest fixtures and historical approved artifacts. **Proof:** raw source freshness/invalid row rejection, deterministic same-day artifact bytes and SHA, five partitions and 400-book bounds, cross-venue duplicate refusal, wrong prior/foreign day rejection where applicable, atomic staging, no overwrite, artifact >900 KiB delivery, deployment-side bytes identical to built artifact.

**Status:** New work. Historic approved source/approval/delivery artifacts are read-only evidence; don't delete them as cosmetic cleanup. Current builder has a single daily build entry; do not restore obsolete multi-stage approval workflow.

#### P11 — Final task graph, test retirement and full acceptance

**Observed behavior:** Seven tools Gradle subprojects participate in task graphs, Docker targets, direct service test dependencies, CI trigger paths, package/lockfile maintenance and documentation. Some tests verify only the internal details of wrappers targeted for retirement.

**Replacement:** Remove subprojects only after the last consumer and all retained behavior have moved to existing owners. Retire orphaned Docker targets, lockfiles, wrappers, generated reports, fixtures and docs. Ensure every mandatory business and quality test is still discoverable and executed, not merely named in configuration.

**Coupling:** verifyAll, verifyCdc, verifyPostgres, manifestCheck, verifyKubernetes, root staticAnalysis, service Java test task graph, Native CMake/CTest and focused Hosted CI. **Proof:** exact mandatory task/test execution, no skipped or zero-test path, source/image/manifest/PG/Kafka/FIX/lease negative oracles, real Docker/Kind cleanup, issue-linked evidence and independent Standards/Spec reviews. Report PRECONDITION BLOCKED where necessary.

**Status:** Existing #314 OPEN supplies earlier program certification; this broader final sweep must reuse it and add only uncovered PG/Market Reference/E2E/domain ownership work. No full Local PASS until the real unfiltered final run has passed and all resources are accounted for.

### Cross-cutting reduction and retirement rules

1. Prioritize removing redundant **integration surfaces** (custom HTTP service, custom OCI decoder, duplicate JSON receipts, manually synchronized inventories) before removing individual one-method classes. Avoid replacing a deep behavior with an equally complex shell framework.
2. Retired tests that only lock obsolete implementation details may be deleted **after** the corresponding external behavior and negative case are covered at the owning seam. Delete no test merely to make a gate green.
3. A domain oracle can remain only after a signed comparison identifies exactly which invariant upstream tools cannot observe; include the minimal retained source size and why further subtraction fails.
4. Do not mistake different authorities for interchangeable metrics: Kafka log end vs stable/committed source, process PID vs container ID vs Pod UID, psql login success vs effective privileges, live top-memory vs cgroup peak/OOM, artifact SHA vs actual mounted bytes.
5. Accepted simplification is measured by tracked custom Java/Python/shell/CMake/Gradle/YAML lines removed and added, number of maintained schemas/command protocols/image targets/third-party dependencies, cycle time and behavior-equivalent oracle coverage. Do not set an arbitrary percentage target or claim maintenance savings from line count alone.

## Testing Decisions

### Universal before/after acceptance protocol

For each ticket, collect a short source-aligned matrix: existing producer/caller, actual input and output, exact positive outcome, at least one consequential negative outcome, candidate native replacement, any missing capability, and orphan cleanup impact. Use the already existing JUnit/Gradle/CMake/CTest or real deployment seam. A replacement is accepted only after observing it on the same pinned or independently attributable source and equivalent scenario. Negative results must remain nonzero/fail-closed; absence of output may not become success. Preserve original causal and transactional semantics, not only JSON field shape.

The minimum reviewable record for each migrated behavior includes: original source/issue/ref, prior vs final command and artifact, positive/negative parity evidence, static/source/CI gate results, changed-files/diffstat (additions and deletions), removed/retained dependencies, residual domain oracles with justification, and Standards/Spec independent review. Post concise evidence to owning GitHub Issue and remove temporary run outputs only after verified resource identity and ownership.

### Required negative-oracle matrix

| Contract | Must still fail or remain distinguishable | Existing highest seam |
|---|---|---|
| Source provenance | effective source edit/add/delete while running, missing config, wrong image/source binding, stale build | Gradle tasks; CDC/Kubernetes JUnit |
| CI failure visibility | Docker down/hung, disk pressure, Gradle nonzero, canceled job, artifact upload failure | native workflow runner outcome |
| Manifest and image | missing resource, invalid strict schema, foreign UID, changed RoleBinding/NetworkPolicy, wrong worker image/config | manifestCheck, kubectl/CRI |
| Resource ownership | foreign namespace/container ID, reused name with new UID, partial failure, attempted nonowned cleanup | kind campaign/JUnit |
| Memory | missing evidence, OOMKilled, cgroup peak-limit violation, restarted container masquerading as old sample | Kubernetes live acceptance |
| Kafka publication | aborted record visible, wrong physical offset, missing partition, partial multi-event output, source commit without output atomicity | Kafka native observations plus Matching domain oracle |
| Lease/recovery | old holder accepted, same-Pod stale metrics, wrong incarnation, incomplete replay, ambiguous broker boundary, premature READY | #315 and Local Gate #268 |
| CDC | outbox without authority, premature ACK, duplicate effects, conflicting envelope, missing insert-only publication or CDC SELECT | verifyCdc, real Kafka/PG/Connect |
| PostgreSQL | wrong run/system identity, overprivileged runtime, PUBLIC grant leak, invalid migration checksum, unsafe rollback | verifyPostgres and authenticated PG tests |
| FIX/operational coordination | Gateway unauthorized reopen, missing durable admission, rejected IOC counted as accepted, missing 5-owner outcomes | real FIX/Gateway/PG Local gates |
| Market Reference | malformed official row, invalid date/eligibility, duplicate symbol, bad allocation, wrong SHA, overwrite of approved day | daily builder + shared artifact contract |
| Native analysis | omitted TU, masked warning, unsupported structured output, wrong pinned version | clang-tidy CI, compile DB, CMake/CTest |
| Evidence | malformed or foreign-run receipt, missing terminal result, incomplete cleanup, suppressed primary failure | existing test task + run-owned witness |

### Final acceptance stages

- **S0 — source reconciliation**: confirm exact current HEAD and working tree, GitHub CLOSED/Open issue evidence, missing commit ancestry and actual code. Do not count unintegrated closed work as reduction. Distinguish observed/source verified, reasoned design and unresolved POC.
- **S1 — focused parity**: each touched slice has both success and necessary failure red/green evidence at its existing interface; existing lint/static/manifest/PG/CDC/native task coverage stays intact.
- **S2 — integration**: run all affected service tests and cross-service contracts, verify no generic framework or duplicated observer was introduced. Cross-module CI build/release dependencies remain valid.
- **S3 — Fresh Local**: one isolated run-owned cluster for the complete applicable formal Gate campaign, exact source and image matching, unfiltered verifyAll and actual tests; all failures reported explicitly and every resource cleaned by original identity. Do not launch separate clusters to obtain a superficially green matrix.
- **S4 — external CI**: verify relevant Hosted workflows with actual successful execution; in the absence of push/runner permission, mark Hosted UNVERIFIED. Local emulation alone is insufficient.
- **S5 — final architecture audit**: consumer→artifact→oracle diff, net actual maintenance reduction, no abandoned fixtures/outputs, README/runbook alignment, independent Standards + Spec review, issue-based retro. A full certification requires every mandatory applicable gate PASS with source evidence and cleanup; otherwise PARTIAL/FAIL/BLOCKED.

Testing prior art includes the project’s existing CDC integration owner, real PostgreSQL service tests, Local Resting Buy JUnit gate, Kustomize manifest checks, same-Pod Matching crash negative tests, Market Reference builder tests, complete verification task contract and Native CTest/clang-tidy workflows. New private-parser unit tests are discouraged if their whole implementation is being retired.

## Out of Scope

- No changes to matching rules, price/time priority, FIX public schema, transaction boundaries, Kafka ACK protocol, service ownership, HTTP/gRPC/protobuf contracts, database schema semantics, lease authority or ordinary business admission policy.
- No blanket removal of tests, CI jobs, Quality Gate rules, static analyzers or negative oracles; no blanket NOLINT, formatting-only churn or dependency upgrades.
- No new staging/production topology, multi-region/high-availability program, cross-owner broker fencing guarantee or new service.
- No change to canonical kind cluster, container registry, shared Kafka topics/slots/offsets, persistent data or historical Market Reference artifacts; no unowned Docker/containerd cleanup.
- No new branch/worktree, reset, stash, restore, push, merge or unauthorized release. Existing uncommitted changes belong to their current owners.
- No automatic closure of #300/#315 or their child issues, and no reclassification of unresolved domain Gate failures as tooling successes.
- No requirement to remove all domain code from the physical tools/ directory; inclusion must be justified by behavior and net maintenance benefit.

## Further Notes

### Relationship to the existing tracker

| Slice | Existing related issues | 2026-12-08 tracker/checkout interpretation |
|---|---|---|
| P0 | #309 | CLOSED, yet current master still contains sampler; reconcile provenance |
| P1 | #304, #305, #306 | CLOSED; source/content equivalence check remains |
| P2 | #302, #303, #307, #308 | first three CLOSED; #308 OPEN; verify exact integrated source |
| P3 | new | OCI import retirement is outside the earlier #300 ticket graph |
| P4 | #310 | OPEN, reuse rather than duplicate |
| P5 | #273, #267–#269, #285/#286, #315–#318 | separate domain owners; no duplicate Gate runner; active source blockers |
| P6 | #312 | OPEN, native observer comparison |
| P7 | new, with #312 | Risk/Matching E2E CLI and evidence contraction |
| P8 | new | Flyway/Java migration ownership and six-service callers |
| P9 | new | restricted database bootstrap/CDC publication |
| P10 | new | Market Reference delivery interface vs independent domain builder |
| P11 | #314, also #311/#313 | #314 OPEN; #311/#313 CLOSED; broaden only unowned final integration gaps |

Do not create second tickets for already covered and integrated behavior. The next /to-tickets phase should inspect all current issue dependencies and resolve actual code state first, then create only missing vertical-slice issues. A CLOSED ticket with an unintegrated local commit is a **source-reconciliation finding**, not authorization to silently cherry-pick or reopen it.

### Concrete code and consumer inventory (informational, validate at ticket start)

This appendix intentionally names present files to satisfy the file-level retirement audit. Unlike the behavior-level decisions above, these paths are an observed snapshot and can change during intervening work.

| Area | Candidate implementation and exclusive tests | Critical known consumers and disposition |
|---|---|---|
| CI host | tools/ci/host_capacity.py; test_host_capacity.py | .github/workflows/ci-business-kind.yml and ci-local-resource-lifecycle.yml: DELETE after reconcile/P0 |
| Kustomize transforms | KubernetesProfile, KubernetesDocuments, ManifestSchemas, PinnedManifestTools | manifestTest, overlays, K8s selected scenario: MIGRATE; keep strict schema, pin and owner negative checks |
| OCI image | KubernetesImageIndex, KubernetesImageArchive, KubernetesImageAttachment, KubernetesImages, KubernetesWorkloadImages, related Image*Tests | kind load, CI build receipt, Pod/CRI runtime: DELETE parser after shadow parity |
| Source/build | KubernetesSource, KubernetesBuildInputs, KubernetesPrerequisites; CdcRunEvidence; Native clang_tidy_ci.py | Gradle inputs, image build, verifyCdc, native CI: MIGRATE, retain bounded effective-input rule |
| Kind core | BoundedCommand, DockerContext, DockerIdentity, KindEnvironment, KindMode, KindApiEgress, KindHealth, KindTopology, OwnedKindCluster, KubernetesClient, KubernetesPortForward | single fresh campaign; MIGRATE, retain exact-owner protection |
| Lifecycle/evidence | VerificationRun, VerificationWorkspace, VerificationContext, VerificationRequest, VerificationResources, KubernetesSettings, KubernetesTeardown, KubernetesDiagnostics, DiagnosticText | root verifyKubernetes + RestingBuyKubernetesTest and risk-command: MIGRATE; minimize stage/receipt logic |
| Memory | LocalMemoryPlan, LocalMemoryBudget, LocalMemoryFootprint, LocalMemoryQuantities, LocalMemoryContainerInventory, LocalMemoryContainers, LocalMemoryCriCommand, LocalMemoryLinuxMetrics, LocalMemoryLive, LocalMemoryPodLifecycle, LocalMemoryIncarnations, LocalMemoryEvidence | #310: DELETE static advisory model where unused, RETAIN minimal OOM/cgroup/incarnation oracle |
| Business/fault tests | RestingBuyKubernetesTest, RiskCommandKubernetesTest, UnifiedMarketDataIsolationKubernetesTest, KubernetesFiveOwnerStress, KubernetesMatchingCrash, KubernetesUnifiedSourceCompletenessOracle, KubernetesCriticalIoc, KubernetesQueryReplay and related negative tests | RETAIN independent observable domain behaviors; strip helpers per #315 without hiding failures |
| Kafka HTTP | KafkaObservationServerMain, KafkaObservationHttpServer, AdminKafkaObservationSession, KafkaObservationSession, MatchingEventsSourcePageReader, KubernetesMatchingObserverTransport | deploy/k8s/verification/critical-consumer-kafka-observer-pod.yaml and Docker helper image: MIGRATE/POC, RETAIN only necessary domain oracle |
| Risk-to-Matching CLI | RiskMatchingE2eVerifierMain, RiskMatchingScenario, RiskAdmissionProbe, KafkaMatchingCommandProbe, MatchingEventObservationMain, MarketDataSnapshotObservationMain, MarketDataSnapshotRecoveryObservationMain, MatchingEventRedeliveryMain, VerifierArguments, VerificationEvidenceWriter, VerificationEvidenceDirectory, VerificationDeadline, VerificationFailure | Gradle application, Kubernetes tests, Dockerfile.risk-matching-e2e-verifier: MIGRATE/RETAIN |
| CDC dependencies | CdcEnvironment, CdcConnect, CdcOwner, CdcRunEvidence, OutboxCdcIntegrationTest, RiskCdcObserverTransport, KafkaPublication, KafkaTransactionalFencingL2Test, PostgresIntegrationTest | verifyCdc/verifyDependencies/verifyPostgres: RETAIN business integration, MIGRATE harness/inventories |
| Recovery evidence | RecoveryEvidenceVerifierMain, CdcCommands, CdcPublicationVerifier, CdcOutboxProbe, CdcPublicationEvidence, CdcConsoleRecord, DependencyRecoveryVerifier, EvidenceFiles, JsonReports, ReportFields | scripts/lib/local-resilience.sh and dependency-tests direct Java imports: MIGRATE CLI/format, RETAIN cross-record semantics |
| Flyway execution | PostgresMigration, PostgresOwnerMigrationMain, MigrationExecutor, VerifiedMigratorDataSource, MigrationCatalogVerifier, MigrationEffectivePrivileges, MigrationGrants, MigrationSchemaGuard, MigrationRunAttestation and per-service RuntimeGrants | six service test build files, dependency-tests, deploy/docker/run-flyway, Dockerfile.flyway-runner: MIGRATE after restricted-role proof |
| PostgreSQL bootstrap | PostgresBootstrap, PostgresBootstrapMain, BootstrapExecutor, BootstrapCatalog, BootstrapSql, ScramVerifier, PostgresPublications, PublicationPhase, PublicationCatalog, PublicationAuthenticatedSessions, PublicationRights, PublicationNonTableRights | services, Flyway runner, Risk/Account Debezium: MIGRATE, RETAIN credential/ownership/ACL safety |
| Market Reference | DailyMarketReferenceWorkflow, OfficialMarketDataNormalizer, OfficialCompanySourceParser, OfficialPriceSourceParser, OfficialTradingCalendarParser, OfficialSourceFreshnessValidator, DailyArtifactStore, ArtifactDeliveryPlanner, ArtifactDeliveryPlan, ArtifactDeliveryType and MarketReferenceBuilderMain | Market Reference contract, Risk/Matching, Local config and docs: RETAIN normalizer/routing; MIGRATE YAML delivery generation |
| Native benchmark | tools/native/verify_capacity_benchmark_args.cmake | Native CTest negative CLI contract: RETAIN unless same external behavior is proven through existing CTest config |

Historical source data, fixture bytes and SHA artifacts must be evaluated as provenance, not deleted automatically as unused code. Test-only implementation details can be retired as their covered external behavior migrates. Each row's final outcome must be recorded as DELETE/MIGRATE/RETAIN/BLOCKED with concrete evidence, not left as a general suggestion.

### Documentation and safety references

- [Existing verification tooling spec](../tools-standard-first-refactor-spec-20261205.md) and [implementation sequence](tools-standard-first-refactor-implementation-sequence-20261205.md).
- [Local safety and Gate ownership](../matching-local-safety-and-verification.md) and [full Local certification runbook](../../verification/local-production-like-certification.md).
- [CDC verification guide](../../verification/cdc-publication-verification.md), [cross-service transaction policy](../../reference/transaction-and-consistency-policy.md), [repo workflow](../../development/development-workflow.md).
- [Repository domain context](../../../CONTEXT.md) and relevant ADRs, especially the Unified Market Data and fresh PostgreSQL boundaries.

This specification provides requirements for /to-tickets; it is **not** an implementation or evidence that either tooling retirement or Local certification has passed.
