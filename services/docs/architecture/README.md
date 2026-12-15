# Target Architecture

These documents define the intended cross-cutting architecture. They describe the target state, not
a claim that every component is already implemented.

- [System boundaries](system-boundaries.md) — topology, ownership, service responsibilities, and the
  end-to-end data flow.
- [Matching service contract](../../../matching-engine/README.md) — maintained
  deterministic ordering, hot-path latency posture, and unverified benchmark
  obligations.
- [Eventing and CQRS](eventing-and-cqrs.md) — command, event, projection, and event-sourcing
  posture.
- [Offline Market Reference authority](../../../config/market-reference/README.md)
  and [canonical artifact contract](../../../docs/reference/market-reference-artifact-contract.md)
  — reviewed routing, validation, delivery and startup safety.
- [Matching ingress and recovery](matching-ingress.md) — fixed partition ownership, LMAX-style
  runtime boundary, replay, publication, and the current partial seam.
- [Kafka protocol](../contracts/kafka-events.md),
  [gRPC calls](../contracts/grpc-apis.md) and
  [consistency/recovery policy](../platform/consistency-recovery-identity-and-errors.md)
  maintain acknowledgement, idempotency and retries without a second architecture
  authority. [Eventing and CQRS](eventing-and-cqrs.md#state-progression-and-compensation)
  retains the compensation boundary.
