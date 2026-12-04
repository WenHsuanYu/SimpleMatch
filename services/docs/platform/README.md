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

## Current acceptance boundaries

These pages remain authoritative for their distinct operating and design
contracts. A source class, selected unit test or overlapping page cannot
replace a recovery procedure or close an unverified acceptance requirement.
The [Local certification runbook](../../../docs/verification/local-production-like-certification.md)
owns complete `verifyAll`, disposable-resource lifecycle and cleanup evidence;
[focused hosted CI](../../../docs/verification/focused-ci-contract.md)
and [manifest validation](../../../docs/verification/manifest-validation.md)
provide narrower checks.

Local five-owner and Unified Market Data recovery, ADR-0019 schema/role
ownership, effective 30-day retention configuration and complete retained-history
replay through the required consumer rebalance windows, CDC first-observation and
provenance reconciliation, and run-owned Kubernetes cleanup are not certified
merely by the presence of their implementations or focused tests. Follow the
individual source-backed owner procedures and leave unresolved requirements
open until their actual integration evidence exists. Non-Local deployment is
outside the current Local acceptance scope.
