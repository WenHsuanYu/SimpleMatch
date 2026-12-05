# Archived Documentation

This directory contains completed execution records, superseded designs, and historical
investigations that are no longer current implementation or certification authorities. The files
remain versioned so their decisions, evidence, and failure analysis stay recoverable without
competing with the active documentation entry points.

Use the current documents for implementation and verification:

- [Service contract index](../../services/docs/README.md) is the current
  service-owned behavior and unfinished-ADR obligation entry point.
- [Phase 1 inventory](../status/archive/phase-1-capability-inventory.md) is a
  retained historical release baseline; current source and owning Issues determine status.
- [Production-like certification runbook](../verification/local-production-like-certification.md) is the current
  local certification procedure.
- [Development workflow](../development/development-workflow.md#deployment-tests) defines deployment
  preflight and failure reporting.

## Archive inventory

| Archived document | Why it is archived | Current authority or replacement |
| --- | --- | --- |
| [phase-0-baseline.md](phase-0-baseline.md) | Historical 2026-07-27 baseline and module inventory. | Historical [Phase 1 inventory](../status/archive/phase-1-capability-inventory.md) and Git history for provenance; source and owning Issues for current status. |
| [phase-1-build-dependency-policy.md](phase-1-build-dependency-policy.md) | Completed build-policy execution gate. | [Dependencies](../development/dependencies.md) and [development workflow](../development/development-workflow.md). |
| [phase-4-data-dictionary.md](phase-4-data-dictionary.md) | Historical clean-install V1 schema record; later service migrations and platform specifications are authoritative. | [Platform data model](../../services/docs/platform/data-model.md), [database architecture](../../services/docs/platform/database-architecture.md), and migrations. |
| [phase-5-market-reference-publisher.md](phase-5-market-reference-publisher.md) | Explicitly superseded runtime Market Reference publisher design. | [ADR 0008](../adr/0008-offline-market-reference-artifact.md), [artifact contract](../reference/market-reference-artifact-contract.md), and [approval workflow](../operations/market-reference-approval-workflow.md). |
| [quality-ratchet-verification.md](quality-ratchet-verification.md) | Point-in-time 2026-08-03 analyzer evidence. | [PMD quality policy](../reference/pmd-quality-policy.md) and the current CI lifecycle. |
| [risk-service-submission-refactor-plan.md](risk-service-submission-refactor-plan.md) | Completed refactor plan and checklist. | [Risk service specification](../../services/risk-service/docs/README.md) and [parameter-safety refactor](../development/domain-parameter-safety-refactor.md). |
| [readme-documentation-refactor-audit.md](readme-documentation-refactor-audit.md) | Completed documentation-navigation audit. | [Target documentation index](../../services/docs/README.md), root README, and source/link review when needed; the automated Markdown link-check gate is retired. |
| [readme-documentation-refactor-spec.md](readme-documentation-refactor-spec.md) | Completed documentation reorganization specification. | The current documentation indexes and repository workflow rules. |
| [taiwan-event-driven-refactor-plan.md](taiwan-event-driven-refactor-plan.md) | Historical master plan whose status and phase checklist no longer describe the completed Phase 1 release. | Historical Phase 1 inventory for provenance; current transaction policy, applicable ADRs, source/Issues and certification runbook for present contracts. |
| [local-production-like-kubernetes-workload-startup.md](local-production-like-kubernetes-workload-startup.md) | Historical startup investigation; prevention checks and executable runbooks now own the workflow. | [Production-like certification runbook](../verification/local-production-like-certification.md), [deployment preflight](../development/development-workflow.md#deployment-tests), and [registry lifecycle](../operations/local-registry-resource-lifecycle.md). |
| [Deployment Test Lessons](../agents/deployment-test-lessons.md) | Historical incident findings and preflight guidance from the retired catalog. | [Deployment preflight and failure reporting](../development/development-workflow.md#deployment-tests). |
| [research-pmd-static-analysis.md](research-pmd-static-analysis.md) | Completed PMD adoption research; its proposed rollout is now implemented by the blocking PMD policy. | [PMD quality policy](../reference/pmd-quality-policy.md) and [development workflow](../development/development-workflow.md). |
| [field-typing-phase2-gates.md](field-typing-phase2-gates.md) | Historical profiling results, SQL, and conditional gates for superseded schema shapes. | [Current database implementation guide](../development/database-implementation-guide.md#current-schema-contract-cleanup), service contracts, and versioned migrations. |
| [Query Security Phase 1 publication](query-security-phase1-publication-20261023/README.md) | Original 2026-10-23 ticket publication and read-back snapshots, preserved without the obsolete scratch ticket copies. | [QS1-01 #188](https://github.com/WenHsuanYu/SimpleMatch/issues/188) through [QS1-07 #194](https://github.com/WenHsuanYu/SimpleMatch/issues/194) own completion status; the [Query service contract](../../services/docs/query-service/README.md) and executable tests own current verification, while [S5 evidence](../verification/archive/query-service-certification.md) is historical. |

## Category-local archives — 2026-12-01 reconciliation

This update uses category-owned `archive/` directories instead of moving all
retired material into this one root. It preserves source-pinned verdicts and
original dates. Relative links changed where necessary because the file path
changed; such a link fix does not create new execution evidence.

| Category | Archived records | Retained authority / reason |
| --- | --- | --- |
| ADR | [0005 superseded runtime routing policy](../adr/archive/0005-market-reference-routing-policy.md), [0006 superseded one-policy-per-day design](../adr/archive/0006-one-routing-policy-per-trading-day.md), [0013 retired Market Data CDC/outbox publication](../adr/archive/0013-market-data-cdc-publication.md), [0020 verification migration record](../adr/archive/0020-native-verification-migration-record.md) | Transition and retired-contract rationale; [ADR-0020](../adr/0020-native-verification-gates-not-custom-verdicts.md) now states the executable current-state design. |
| Plans | [S4](../plans/archive/shell-test-reduction-s4.md), [S5](../plans/archive/shell-test-reduction-s5.md), [S6](../plans/archive/shell-test-reduction-s6.md), [CI scope transition](../plans/archive/verification-ci-scope-decision-legacy.md), [parent final acceptance](../plans/archive/shell-test-reduction-final-acceptance.md), [H2 removal](../plans/archive/h2-removal.md), [category E](../plans/archive/category-e-reassessment.md), [certification-tool simplification](../plans/archive/certification-tool-simplification.md), [evidence-reuse alternatives](../plans/archive/certification-reuse-alternatives.md), [portfolio architecture review](../plans/archive/portfolio-market-data-simplification-review-20261128.md), [conditional TV2 Fork research](../plans/archive/librdkafka-tv2-fork-spec.md), [unselected multi-owner Gateway expansion](../plans/archive/quickfix-gateway-session-scale-out.md) | Historical or superseded trade-offs; [current CI policy](../plans/verification-ci-scope-decision.md) and [Local runbook](../verification/local-production-like-certification.md) own acceptance. |
| Verification | [Local certification transition](../verification/archive/local-production-like-certification-legacy.md), [CDC recovery transition](../verification/archive/cdc-publication-verification-legacy.md), [retired phase graph](../verification/archive/local-certification-phase-dag.md), [retired Shell implementation](../verification/archive/local-certification-phase-dag-implementation.md), [cache-reuse measurement](../verification/archive/local-certification-reuse-measurement.md), [Disruptor design/migration records](../verification/archive/native-disruptor-sequencing-20261119.md), [development certification](../verification/archive/current-local-certification.md), [evidence audit](../verification/archive/local-certification-evidence-audit.md), [legacy Market Data certification](../verification/archive/runtime-market-data-projection-certification.md), [schema cleanup/follow-up/hardening](../verification/archive/schema-contract-cleanup-record.md), [QuickFIX integration evidence](../verification/archive/quickfixj-integration-evidence.md) | Source-pinned historical results or superseded implementations; current [Local runbook](../verification/local-production-like-certification.md) and [CDC verification](../verification/cdc-publication-verification.md) own current procedures. |
| Research | [Shell framework feasibility](../research/archive/shell-test-framework-feasibility.md), [S4 Helm assessment](../research/archive/helm-adoption-assessment.md), [Kafka/Debezium 2026-08 topology research](../research/archive/kafka-debezium-multinode-kind.md) | Completed dated evaluations, not the active tool/version or deployment contract. |
| Agents | [2026-11-27 instruction quality review](../agents/archive/agents-instructions-quality-review.md) | Point-in-time audit of a now-superseded 202-line `AGENTS.md` draft; its automation proposals were not approved as current Local acceptance. Current instructions and source-backed checks live in [AGENTS.md](../../AGENTS.md) and the [development workflow](../development/development-workflow.md). |
| Plans — completed follow-ups | [S0 closed inventory and JSON ledgers](../plans/archive/shell-test-reduction-s0/README.md), [Shell migration specification](../plans/archive/shell-test-framework-migration-spec.md), [contributor workflow comparison](../plans/archive/certification-user-workflow-options.md), [#270 closure/traceability](../plans/archive/local-unified-market-data-270-traceability.md), [#270 ticket retro](../plans/archive/local-unified-market-data-270-retro.md), [superseded Market Data CDC specification](../plans/archive/market-data-cdc-publication-spec.md), [Native clang-tidy pilot](../plans/archive/native-clang-tidy-google-spec.md), [completed Native FFI slice](../plans/archive/native-ffi-resource-safety-modernization-20261120.md) | #196 and #270 completed their **specified scope**, not the later ADR-0018/0019 and #267–269 gates. [#208 PMD expansion](../plans/archive/pmd-static-analysis-policy-expansion-spec.md) and [#210 remediation](../plans/archive/native-clang-tidy-issue-210-remediation-20261127.md) are complete; the [final #210 risk disposition](../plans/archive/native-clang-tidy-modernization-20261205.md) retains bounded follow-ups. Current policy is the [PMD reference](../reference/pmd-quality-policy.md) and [Native policy](../reference/native-static-analysis.md). |
| Verification — dated implementation evidence | [#210 Native source review](../verification/archive/native-clang-tidy-issue-210-current-20261120.md) and [per-site CSV evidence](../verification/archive/native-clang-tidy-issue-210-hosted-20261117-sites.csv), [Matching Kafka Transactions broker evidence](../verification/archive/matching-kafka-transactions-l2-20261124.md), [Lease clock/fencing evidence](../verification/archive/matching-lease-clock-and-fencing-20261124.md), [Matching capacity measurements](../verification/archive/matching-capacity-issue-217.md), [TV2 prototype evidence](../verification/archive/librdkafka-tv2-g1-issue-220-20261126.md), [retired mixed-outage runner](../verification/archive/critical-consumer-failure-certification.md), [Query S5 topology](../verification/archive/query-service-certification.md), [ASD diagnostic slice](../verification/archive/asd-ste100-native-diagnostics-20261130.md) | Source-pinned PASS/FAIL, site decisions and **UNVERIFIED** gates remain exactly scoped. Current executable tests and the active [Matching L2 plan](../plans/matching-l2-execution-gates-20261124.md), [Lease plan](../plans/matching-lease-deadline-and-clock-safety-20261120.md) retain incomplete obligations; [#210 final disposition](../plans/archive/native-clang-tidy-modernization-20261205.md) is closed; this move claims no new certification. |
| Research — storage failure | [Kind worker-loss assessment](../research/archive/kind-storage-worker-loss.md) | #144 research question resolved; the current [Matching fleet recovery contract](../../services/docs/platform/matching-fleet-recovery.md) retains the untested worker-loss and local-path PV limitations. |
| Status — completed release baseline | [Phase 1 capability inventory](../status/archive/phase-1-capability-inventory.md) | #10/#119 original Phase 1 work was closed. Current accepted ADR-0018/0019 implementation status instead comes from source and owning Issues. |
| Platform — legacy operation | [Market Data Projection/Streamer rebuild](../../services/docs/platform/archive/marketdata-projection-rebuild.md) | Retired CDC/Redis/offset-reset procedure. The current [Unified Market Data runbook](../../services/docs/platform/unified-market-data-local.md) explicitly forbids applying the old reset to Unified state. |
| Reference — absorbed into service contracts | [Account Phase 6 implementation reference](../reference/archive/account-reservation-authority.md), [Risk Phase 7 durable admission reference](../reference/archive/durable-risk-admission.md) | Durable local transaction, idempotency and reconciliation obligations are now maintained in the [Account](../../services/account-service/docs/README.md) and [Risk](../../services/risk-service/docs/README.md) service contracts; source-aligned tests remain the behavioral oracle. |
| Architecture — absorbed or superseded | [Ordering and latency](../../services/docs/architecture/archive/ordering-and-latency.md), [offline routing architecture note](../../services/docs/architecture/archive/routing-policy-projection.md), [retired Routing Policy migration certification](../../services/docs/architecture/archive/routing-policy-certification.md) | The [Matching owner contract](../../matching-engine/README.md#ordering-critical-path-latency-and-acceptance-boundary) maintains ordering and the unverified latency goal; the [artifact contract](../reference/market-reference-artifact-contract.md) and [offline builder](../../config/market-reference/README.md) maintain routing and delivery. Former runtime Market Reference publication is historical only. |
| Contracts — completed implementation record | [#129 Matching Events V1 implementation](../../services/docs/contracts/archive/matching-events-v1-implementation.md) | Original module and fixture evidence remains traceable; the [active Kafka wire contract](../../services/docs/contracts/kafka-events.md) owns V1 binary identity, exact fixture hashes, consumer invariants and outstanding ADR-0012 atomicity. |
| Platform — duplicate toolchain overview | [Development environment](../../services/docs/platform/archive/development-environment.md) | Monorepo toolchain and workflow are maintained in the [development workflow](../development/development-workflow.md), [dependency guide](../development/dependencies.md), and [local onboarding](../onboarding/local-development.md), rather than as another target-platform authority. |
| Query — completed Phase 1 security slices | [QS1-01 opaque authentication](../../services/docs/query-service/archive/opaque-authentication.md), [QS1-02 Account](../../services/docs/query-service/archive/account-read-authorization.md), [QS1-03 Order](../../services/docs/query-service/archive/order-read-authorization.md), [QS1-04 Executions](../../services/docs/query-service/archive/execution-read-authorization.md), [QS1-05 Market](../../services/docs/query-service/archive/market-read-authorization.md) | These source-pinned implementations and narrow Lab results are retained intact. The [Query owner contract](../../services/docs/query-service/README.md#current-http-security-boundary) now holds their shared CURRENT HTTP/auth/transaction invariants. The active [security target specification](../../services/docs/query-service/security-external-access-spec.md), [decision register](../../services/docs/query-service/security-decision-register.md), and [phase plan](../plans/query-security-cache-implementation.md) still own unfinished external transport, capacity semantics, cache and certification gates. |
| Query — policy lifecycle and accepted Lab evidence | [Original R19 Lab and selected-Jupiter transition record](../../services/docs/query-service/archive/lab-policy-lifecycle.md) | Current [Query policy-replacement acceptance](../../services/docs/query-service/README.md#verification-and-historical-topology) specifies the singleton stop/fence, full authorization matrix and synthetic Kafka catch-up contract with executable Jupiter test ownership. The archived two-namespace Lab and #202 source-pinned results are not current `verifyAll` or production claims. |
| Architecture — redundant reliability overview | [Reliability and consistency](../../services/docs/architecture/archive/reliability-and-consistency.md) | The [Kafka](../../services/docs/contracts/kafka-events.md) and [gRPC](../../services/docs/contracts/grpc-apis.md) contracts own delivery/retry semantics; the [platform consistency policy](../../services/docs/platform/consistency-recovery-identity-and-errors.md) owns admission and recovery; [Eventing and CQRS](../../services/docs/architecture/eventing-and-cqrs.md#state-progression-and-compensation) retains state progression and compensation. ADR-0012 remains unfinished. |

Documents with accepted but **unfinished** requirements, unique unresolved
acceptance obligations, or uncertain replacement authority are not archived
merely because they are old. An accepted ADR is not equivalent to implemented
or certified source. The older review below is intentionally preserved as a
dated history of the then-current layout and does not override this update.

**2026-12-01 link and byte-integrity check:** across 226 first-party
Markdown files (excluding generated/build/private directories), no active
document has a missing relative-link target. The 136 known unresolved links
are contained entirely in the archived S0 ledger and refer to intentionally
retired Shell programs; an additional archived S0 memory-budget heading is
historical and no longer present at its old anchor. All 17 moved
Native CSV ledgers and both S0 JSON ledgers match their Git baseline
byte-for-byte (SHA-256). These checks prove file preservation and link
navigation, **not** source behavior, current CI or `verifyAll`.

Remaining active plans contain unfinished or unverified authorization,
implementation or acceptance gates, notably #210 Native analyzer triage,
Matching producer fencing/Lease recovery, Query external security and cache,
service-owned Flyway/schema/role provisioning, and ADR-0018 global topology
retirement. Current `docs/verification/` runbooks describe reusable
execution responsibilities. They stay active until the same live contracts
are source-backed and merged into their owning service or operator entry
point; archive consolidation cannot weaken required assertions or confer
acceptance.

The field-typing record is now archived because its own historical boundary and current database
guide supersede the old schema instructions. Its original failed/blocked findings remain intact.
The review below records the earlier retention decision rather than the current file layout.

## Documentation review — 2026-09-05

The active `docs/` tree was reviewed against repository references, current implementation status,
and the documentation authority rules. The following documents were intentionally retained:

| Active document | Why it remains active |
| --- | --- |
| `field-typing-phase2-gates.md` | Contains conditional, failed, and blocked type-migration gates with no completed replacement. |
| `quickfix-gateway-session-scale-plan.md` | Contains unchecked same-owner restart, shared-state, and standby-failover work and is linked by the Gateway documentation. |
| `local-certification-phase-dag*.md`, certification runbooks, and deployment guides | Define current executable interfaces, acceptance boundaries, or retained evidence requirements. |
| `phase-6-account-reservation-authority.md` and `phase-7-durable-risk-admission.md` | Remain concise implementation/domain records referenced by current service and transaction documentation. |

The review moved only the PMD research document because its own status says it is a pre-rollout
proposal and the current PMD policy has superseded its implementation guidance. Forwarding pages
and already-archived documents preserve historical links.

The archive is not a second source of truth for implementation status or release evidence.
S5 retired the transaction-criteria structure checker and its dedicated CI workflow.
The historical acceptance sections remain available for review.
See the [retirement disposition](../plans/archive/shell-test-reduction-s5.md) for current owners and coverage limits.
New implementation, deployment, or
certification links must target the active documents above; the forwarding pages at the two formerly
referenced paths exist only to preserve older links.
