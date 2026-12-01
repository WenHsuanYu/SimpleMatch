# Platform contracts and operator procedures

These documents own distinct cross-cutting platform rules and operating boundaries.
They distinguish source-backed CURRENT procedures from accepted TARGET requirements,
open phase gates, and dated certification evidence. Do not merge incompatible
operator recovery procedures merely because they share PostgreSQL or Kafka.

- [Data model](data-model.md) — target records, projections, identity ownership, and authority.
- [Database architecture](database-architecture.md) — database topology and schema ownership.
- [Consistency, recovery, identity, and error boundaries](consistency-recovery-identity-and-errors.md)
  — synchronous admission semantics, WAL/sidecar recovery, reconciliation, canonical identity, and
  operator-versus-client error-message rules.
- [Configuration](configuration.md) — configuration ownership and boundaries.
- [Development workflow](../../../docs/development/development-workflow.md),
  [dependencies](../../../docs/development/dependencies.md) and
  [local onboarding](../../../docs/onboarding/local-development.md) — maintained
  toolchain, build and repository workflow. The former
  [environment overview](archive/development-environment.md) is historical.
- [Deployment](deployment.md) — local composition, Kubernetes deployment, and service discovery.
- [Matching fleet recovery](matching-fleet-recovery.md) — partition ownership, Lease fencing, and
  the normal no-force-delete recovery procedure.
- [Gateway admission operations](gateway-admission-operations.md) — five-state admission control,
  operator commands, audit records, and operational-status boundaries.
- [Query-service projection replay](query-service-rebuild.md) — authenticated reset, dual consumer
  group replay and convergence; Redis repair applies only where that optional adapter is enabled,
  not to the current Redis-disabled Local overlay.
- [Unified Market Data Local recovery](unified-market-data-local.md) — five-partition
  source-completeness proof, PostgreSQL-before-ACK, bounded gRPC streams and
  one-shot generation rebuild. It prohibits applying the retired CDC/Streamer
  offset-reset procedure to Unified state.
- [Observability](observability.md) — traces, logs, metrics, dashboards, and alerts.
- [Testing](testing.md) — layered verification and certification posture.
- [Troubleshooting](troubleshooting.md) — first diagnostic checks for common operating failures.

## Document-retirement review (2026-12-01)

**Decision: retain all active platform and operator pages below.** Archival requires
three independent proofs: the page no longer owns a distinct requirement, a
source-backed executable replacement covers every applicable procedure, and
all acceptance obligations formerly owned by the page are demonstrably closed.
First check **Local applicability**: a fully superseded, retired, optional or
Staging/Production-only requirement is not an open Local acceptance obligation.
Preserve historical evidence but do not require a discontinued architecture's
old test to pass. The following conclusions address Local only; they do not
certify deployment or promotion outside Local.
Finding a source class, a focused test, or an overlapping description is not
enough. This is a static review of `master` `5cb5363f` and the existing dirty
workspace, **not** a successful execution or a new certification baseline.

| Active page | Distinct responsibility (reason to retain) | Executable equivalent? | Acceptance closure |
| --- | --- | --- | --- |
| [Data model](data-model.md) | Owner of business facts, authority and projection semantics | **No**; Protobuf and SQL test selected shapes, not the ownership policy | ADR-0019 schema/role cutover open |
| [Database architecture](database-architecture.md) | Owner of schema isolation, grants and CDC publication boundaries | **Partial**; PostgreSQL bootstrap and migration tooling cover T01/T02 only | ADR-0019 service V1, grants and Local authorization unverified |
| [Consistency/recovery/identity](consistency-recovery-identity-and-errors.md) | Owner of uncertain Risk outcomes, Gateway WAL reconciliation and client-safe error semantics | **Partial**; Risk/Gateway tests cover seams, not the cross-service policy as a whole | Current-source deployed recovery unverified |
| [Configuration](configuration.md) | Owner of resolution, immutability and secret-scope rules | **Partial**; [runtime configuration](../../../docs/reference/runtime-configuration.md) lists concrete settings | Local effective configuration and legacy-path isolation unverified; other environments not in scope |
| [Deployment](deployment.md) | Owner of topology, security boundaries and discovery | **Partial**; `manifestCheck` renders statically | Local five-owner/UMD, PostgreSQL ownership and current `verifyAll` not certified |
| [Matching fleet recovery](matching-fleet-recovery.md) | Owner of Lease/PVC fencing and no-force-delete recovery | **Partial**; Native permit and Kubernetes tests cover selected faults | CSI/RWOP worker-loss recovery unverified |
| [Gateway admission operations](gateway-admission-operations.md) | Owner of authenticated operator actions and readmission safety | **Partial**; HTTP controller and selected Kubernetes smoke | Five-owner cutover and complete Local acceptance unverified |
| [Query rebuild](query-service-rebuild.md) | Owner of Query-only reset, dual source groups and operator credential | **Partial**; `KubernetesQueryReplay` covers selected Jupiter path | Current Local Query recovery and complete Local run not certified; optional external phases excluded |
| [Unified Market Data Local](unified-market-data-local.md) | Owner of source completeness, committed snapshot streams and generation rebuild | **Partial**; Unified source/rebuild and focused verification exist | 30-day retained-history/rebalance latency not calibrated; full recovery and complete Local acceptance unverified |
| [Observability](observability.md) | Owner of durable Risk CDC identity/freshness and cross-service telemetry safety | **Partial**; observer source and `verifyCdc` cover narrower seams | Deployed CDC metric/first-observation and ADR-0019 grants unverified |
| [Testing](testing.md) | Owner of verification-layer selection and boundary assertions | **Partial**; Gradle tasks exist but cannot replace test-coverage policy | Current clean-source `verifyAll` evidence absent |
| [Troubleshooting](troubleshooting.md) | Owner of cross-service first-line diagnosis, not recovery authorization | **No**; individual runbooks do not replace cross-boundary triage | No certified trade-correction protocol or comprehensive diagnostic replacement |
| [Local operation manual](../../../docs/operations/operation-manual.zh-TW.md) | Owner of the end-to-end operator CLI workflow | **Partial**; individual CLI/Gradle tasks cover steps | Current complete Local run/cleanup not established |
| [Registry and resource lifecycle](../../../docs/operations/local-registry-resource-lifecycle.md) | Owner of deletion scope, resource identity and cleanup safety | **Partial**; cleanup and resource-report scripts cover selected paths | Current resource/cleanup and protected-image evidence unverified |
| [Market Reference approval](../../../docs/operations/market-reference-approval-workflow.md) | Owner of candidate, FINAL and independent operator approval | **Partial**; builder CLI/tests do not replace approval/review procedure | Local approved FINAL provenance and consuming workloads require current run evidence |

The [current full Local runbook](../../../docs/verification/local-production-like-certification.md)
owns `verifyAll` evidence; [focused hosted CI](../../../docs/verification/focused-ci-contract.md)
and [static manifests](../../../docs/verification/manifest-validation.md) have
separate, narrower verdicts. Preserve the additional active Native, CDC,
Risk/Account, Risk-to-Matching, Gateway and critical-consumer verification
procedures while their source-aligned acceptance remains required. Historical
PASS and static source inspection do not close those obligations. Do not
re-archive a runbook merely because a later document links to its owner.
