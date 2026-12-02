# SimpleMatch Service Contracts

The service-owned documents below are the primary maintained contracts.
Each separates **CURRENT** source behavior, **TARGET** still-applicable Local but
unfinished ADR obligations, **HISTORICAL** evidence and **UNVERIFIED**
deployment or certification claims. Source, configuration, executable tests
and owning GitHub Issues control actual implementation status. A plan,
old ADR or dated PASS cannot supersede current source or establish a new
Local deployment result.

Keep **still-applicable Local ADR obligations** active until their implementation
and required Local acceptance are verified; copying requirements into a
service contract does not establish completion. A superseded, retired or
Local-inapplicable design is not an outstanding gate merely because its
historical tests never passed. Reconcile the successor owner, source and
traceability before archiving it. Retired plans, studies and source-pinned
evidence belong in their category
`archive/` after references and unique acceptance obligations have been
reconciled. Cross-service invariants live in `CONTEXT.md` and
`GLOSSARY.md`; services link rather than redefine their wire formats.
Only Local source, operations and acceptance are currently in review scope.
Other environments' promotion and optional multi-owner/scale-out work are
not prerequisites to claiming a correctly verified Local-only scope.

- [Phase 1 Trading Release inventory](../../docs/status/archive/phase-1-capability-inventory.md) —
  retained release baseline, source-scoped evidence, dependencies, and historical acceptance.
  Use owning GitHub Issues for later implementation status and current gate dependencies.
- [Architecture](architecture/README.md)
- [Contracts](contracts/README.md)
- [Platform](platform/README.md)

## Maintained service contracts

- [Account service](../account-service/docs/README.md)
- [Risk service](../risk-service/docs/README.md)
- [QuickFIX gateway](../quickfix-gateway/docs/README.md)
- [Persistence service](../persistence/docs/README.md)
- [Query service](query-service/README.md)
- [Native Matching](../../matching-engine/README.md)
- [Unified Market Data](../unified-market-data/README.md)

The [new Unified PostgreSQL Flyway owner](../unified-market-data/README.md)
has an independently tested fresh V1 schema and restricted role contract.
Its isolated Kafka/gRPC and Local manifest candidates are implemented, but
run-owned credentials, manifest integration and live acceptance still require
#282/#284/#285; this owner is not yet a deployed service.

The [Market Reference offline builder](../../config/market-reference/README.md)
is a CLI capability, not a continuously running market-data service.
The old Projection/Streamer/Market Data CDC pipeline is not a second
approved service contract. Generic PostgreSQL provisioning tools retain
their own command-interface README files, not an application business contract.

## Boundary ownership for further consolidation

The following sources were checked when evaluating consolidation. This is a
navigation and ownership index, not a second definition of any wire value or a
certification report. Retain a separate page when the protocol or failure
domain has an independent owner, recovery procedure, or unverified gate.

| Boundary | Maintained authority | Source or acceptance seam |
| --- | --- | --- |
| Matching Kafka records and replay | [Kafka events](contracts/kafka-events.md) | [Runtime Protobuf](../../proto/matching_runtime_v1.proto); [ADR-0012](../../docs/adr/0012-atomic-kafka-publication-with-downstream-convergence.md) atomic publication remains open |
| Synchronous admission and Market Data gRPC | [gRPC APIs](contracts/grpc-apis.md) | [Risk](../../proto/risk_v2.proto), [Account](../../proto/account_v2.proto) and [Market Data](../../proto/marketdata_service.proto) descriptors; Local Unified recovery/validation is independent of global configuration retirement |
| External FIX 4.4 | [FIX gateway](contracts/fix-gateway.md) | [FIX dictionary](../../config/quickfix/fix-spec/FIX44.xml) and [Gateway owner](../quickfix-gateway/docs/README.md); multi-owner scale-out is not certified |
| Typed v2 business values | [V2 domain contracts](contracts/v2-domain-contracts.md) | [Orders](../../proto/orders_v2.proto), [Account](../../proto/account_v2.proto) and [Matching](../../proto/matching_v2.proto) descriptors |
| Gateway admission and recovery | [Operations](platform/gateway-admission-operations.md) and [consistency policy](platform/consistency-recovery-identity-and-errors.md) | Operator gate, durable WAL/sidecar and reconciliation have distinct owners |
| Matching Lease and storage recovery | [Fleet recovery](platform/matching-fleet-recovery.md) | Native Lease fencing and CSI/RWOP target; cross-worker failover is unverified |
| Query projection recovery | [Query rebuild](platform/query-service-rebuild.md) | [Query reset controller](../query-service/src/main/java/com/simplematch/queryservice/runtime/QueryProjectionRebuildController.java); reset only Query-owned state |
| Unified Market Data recovery | [Local Unified runbook](platform/unified-market-data-local.md) | [Unified service owner](../unified-market-data/README.md); verify the exact Local source revision before execution; no legacy CDC or offset-reset shortcut |
| PostgreSQL roles, schema and publication | [Database architecture](platform/database-architecture.md) | [ADR-0019](../../docs/adr/0019-postgresql-bootstrap-role-and-schema-ownership.md) and its unfinished service Flyway/grant/CDC acceptance |
| Local transaction and phase-gate policy | [Transaction policy](../../docs/reference/transaction-and-consistency-policy.md) | Database commit/rollback/concurrency proof is separate from gRPC outcome and Gateway recovery rules |
| Deployment and verification | [Deployment](platform/deployment.md), [test-layer policy](platform/testing.md) and [complete Local runbook](../../docs/verification/local-production-like-certification.md) | [Gradle verifyAll selection](../../gradle/complete-verification.gradle.kts); rendered manifests and focused tests cannot establish a current full Local PASS |

The [Matching P0–P5 design/gates](../../docs/plans/matching-l2-execution-gates-20261124.md),
[Query phased plan](../../docs/plans/query-security-cache-implementation.md),
[ADR-0018 topology decision](../../docs/adr/0018-single-five-owner-topology-and-unified-market-data.md)
and [ADR-0019 PostgreSQL bootstrap](../../docs/adr/0019-postgresql-bootstrap-role-and-schema-ownership.md)
retain their design and source-specific evidence. Only applicable Local gates
block Local completion; optional external Query phases, historical Kafka/Market
Data alternatives and Staging/Production promotion do not. Neither this index
nor a service README closes any still-applicable gate. Query replay must not reset a
Unified checkpoint, and a Unified source proof must not reset Query or any
critical Kafka consumer group.

## Supporting cross-service references (not additional service authorities)

- [Domain context map](../../CONTEXT.md) and [vocabulary](../../GLOSSARY.md)
  own shared boundaries and naming.
- [Complete Local verification runbook](../../docs/verification/local-production-like-certification.md)
  owns the runnable `verifyAll` selection and evidence contract.
- [Accepted but unfinished decisions](../../docs/adr/) retain their
  original scope, rationale and outstanding gates.
