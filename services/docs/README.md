# SimpleMatch Service Contracts

The service-owned documents below are the primary maintained contracts.
Each separates current behavior and still-applicable unfinished obligations.
Source, configuration, executable tests and owning GitHub Issues control implementation status.

Keep still-applicable obligations until their required implementation and acceptance are verified.
Remove obsolete requirements without weakening current contracts.
Cross-service invariants live in `CONTEXT.md` and `GLOSSARY.md`; services link rather than
redefine their wire formats. Local source, operations and acceptance are the current scope.
External promotion and optional scale-out are independent.
- [Architecture](architecture/README.md)
- [Contracts](contracts/README.md)
- [Platform](platform/README.md)

## Maintained service contracts

- [Account service](../account-service/docs/README.md)
- [Risk service](../risk-service/docs/README.md)
- [QuickFIX gateway](../quickfix-gateway/docs/README.md)
- [Trade Ledger service](../trade-ledger/docs/README.md)
- [Trading Query](trading-query/README.md)
- [Native Matching](../../matching-engine/README.md)
- [Market Data](../market-data-service/README.md)


The [Market Reference offline builder](../../config/market-reference/README.md)
is a CLI capability, not a continuously running market-data service.
Generic PostgreSQL provisioning tools retain
their own command-interface README files, not an application business contract.

## Boundary ownership for further consolidation

Retain a separate page only for a distinct protocol, failure domain or outstanding requirement.

| Boundary | Maintained authority | Source or acceptance seam |
| --- | --- | --- |
| Matching Kafka records and replay | [Kafka events](contracts/kafka-events.md) | [Runtime Protobuf](../../proto/simplematch/v1/matching.proto); [ADR-0012](../../docs/adr/0012-atomic-kafka-publication-with-downstream-convergence.md) |
| Synchronous admission and Market Data gRPC | [gRPC APIs](contracts/grpc-apis.md) | [Risk](../../proto/simplematch/v1/risk.proto), [Account](../../proto/simplematch/v1/account.proto) and [Market Data](../../proto/simplematch/v1/marketdata.proto) descriptors; Local Market Data recovery/validation is independent of global configuration retirement |
| External FIX 4.4 | [FIX gateway](contracts/fix-gateway.md) | [FIX dictionary](../../config/quickfix/fix-spec/FIX44.xml) and [Gateway owner](../quickfix-gateway/docs/README.md); multi-owner scale-out is not certified |
| Typed v2 business values | [V2 domain contracts](contracts/v2-domain-contracts.md) | [Common](../../proto/simplematch/v1/common.proto), [Risk](../../proto/simplematch/v1/risk.proto), [Account](../../proto/simplematch/v1/account.proto) and [Matching](../../proto/simplematch/v1/matching.proto) descriptors |
| Gateway admission and recovery | [Operations](platform/gateway-admission-operations.md) and [consistency policy](platform/consistency-recovery-identity-and-errors.md) | Operator gate, durable intent and reconciliation have distinct owners |
| Matching lifecycle and Kafka recovery | [Fleet recovery](platform/matching-fleet-recovery.md) | [ADR-0023](../../docs/adr/0023-native-matching-lifecycle-and-kafka-recovery.md) target; integrated acceptance pending, no automatic cross-node takeover requirement |
| Trading Query projection recovery | [Trading Query](trading-query/README.md) | Durable checkpoint seek and ordinary restart |
| Market Data recovery | [Local Market Data runbook](platform/market-data-service-local.md) | [Market Data service owner](../market-data-service/README.md); verify the exact Local source revision before execution; no legacy CDC or offset-reset shortcut |
| PostgreSQL roles, schema and publication | [Database architecture](platform/database-architecture.md) | [ADR-0019](../../docs/adr/0019-postgresql-bootstrap-role-and-schema-ownership.md), service Flyway/grant/CDC contracts |
| Local transaction and phase-gate policy | [Transaction policy](../../docs/reference/transaction-and-consistency-policy.md) | Database commit/rollback/concurrency proof is separate from gRPC outcome and Gateway recovery rules |
| Deployment and verification | [Deployment](platform/deployment.md), [test-layer policy](platform/testing.md) and [complete Local runbook](../../docs/verification/local-production-like-certification.md) | Select required native entry points; rendered manifests and focused tests cannot establish a current full Local PASS |

The [Matching Local safety and verification plan](../../docs/plans/matching-local-safety-and-verification.md),
[Trading Query phased plan](../../docs/plans/query-security-cache-implementation.md),
[ADR-0022 topology decision](../../docs/adr/0022-environment-topology-and-derived-capacity.md)
and [ADR-0019 PostgreSQL bootstrap](../../docs/adr/0019-postgresql-bootstrap-role-and-schema-ownership.md)
retain their respective scopes. Only applicable Local gates
block Local completion; optional external Trading Query phases and Staging/Production promotion do not. Neither this index
nor a service README closes any still-applicable gate. Recovery preserves unrelated checkpoints
and consumer groups.

## Supporting cross-service references (not additional service authorities)

- [Domain context map](../../CONTEXT.md) and [vocabulary](../../GLOSSARY.md)
  own shared boundaries and naming.
- [Complete Local verification runbook](../../docs/verification/local-production-like-certification.md)
  owns native verification selection and the evidence contract.
- [Accepted architecture decisions](../../docs/adr/) define current design constraints.
