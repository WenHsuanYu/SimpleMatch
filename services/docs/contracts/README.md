# Cross-service protocol contracts

This area owns cross-service protocol semantics and compatibility rules.
The checked-in Protobuf descriptors and FIX dictionary are authoritative for
field numbers, service methods, and external FIX values; these pages maintain
the shared behavioral obligations. A documented TARGET is not proof of CURRENT
source implementation or deployment.

- [Kafka event contracts](kafka-events.md) — topics, ordering, delivery, and event identity.
- [V2 domain contracts](v2-domain-contracts.md) — production typed admission values,
  command/event categories, and the boundary against retired Risk v1 interfaces.
- [gRPC API contracts](grpc-apis.md) — synchronous admission, deadlines, retries, and idempotent
  writes.
- [FIX gateway contract](fix-gateway.md) — the external FIX 4.4 boundary and execution-report
  mapping.

The [#129 Matching Events V1 implementation record](archive/matching-events-v1-implementation.md)
retains original source-pinned implementation and fixture evidence. Its
normative event identity, raw-value hashes, consumer constraints and Kafka
publication boundaries are maintained in [Kafka event contracts](kafka-events.md);
the historical record does not certify the current source or ADR-0012.

Service-local implementation and certification material remains with its owning service. New
cross-service links should target a canonical document in this area rather than reproduce its rules.
The accepted [ADR-0012](../../../docs/adr/0012-atomic-kafka-publication-with-downstream-convergence.md)
Kafka atomic publication gate remains open; event identity fixtures and current ACK
handling must not be reported as evidence that transactions are active.
