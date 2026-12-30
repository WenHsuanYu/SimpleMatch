# Trading Query security implementation plan

Future external transport, production authorization lifecycle and account-data design require separate approval. The current application and R18/R19 contracts are in the [Trading Query overview](../../services/docs/trading-query/README.md); the [external security specification](../../services/docs/trading-query/security-external-access-spec.md) and [open decisions](../../services/docs/trading-query/security-decision-register.md) govern future work.

## Authorized reads and minimal business freshness

Use one cohesive application read boundary and thin JDBC adapters. Read ownership, scoped
payload/collection and any associated checkpoint summary in a short read-only REPEATABLE READ
transaction; check grants against trusted ownership before returning data. Check every returned
identity and reject inconsistent durable rows. This avoids separate SELECTs observing different
ownership/checkpoint snapshots; readOnly alone is not a snapshot-isolation guarantee. Keep
credential verification and non-database work outside the transaction. Preserve the projection data/checkpoint writer transaction.

The v1 envelope retains data and minimal freshness
containing projectionState: NO_GAP_RECORDED, RECOVERY_REQUIRED or UNKNOWN. NO_GAP_RECORDED means
the nonempty visible checkpoint snapshot contains only known READY states; it proves neither
complete source-partition coverage nor that the source is caught up. A known GAP_DETECTED maps
to RECOVERY_REQUIRED; otherwise absent/unsupported checkpoint state maps to UNKNOWN, and only
the remaining nonempty all-READY case maps to NO_GAP_RECORDED. Test mixed states. These are observations about recorded projection progress,
not statements of upstream authority or current tradable capacity. Do not emit topic, partition,
offset, raw recovery strings, fabricated asOf or resource revision on ordinary routes.

The data/freshness.projectionState shape exposes coarse recovery information without topology. Full checkpoint
state remains on operations-read /freshness; include only nonsecret active policy identity there
for per-replica verification, with no account-grant contents or verifier material. Liveness and
readiness do not expose policy/DB/topology details. HTTP health/readiness is not zero-lag proof.

Market Reference also uses PostgreSQL-only reads. Keep artifact data meaning separate from Kafka progress.
The short PostgreSQL snapshot covers stored data and observed checkpoint state; it is not a
shared upstream business-event time or proof that all source events arrived. If a path cannot
provide this snapshot, label its freshness as an independent diagnostic observation rather
than claiming same-snapshot consistency. Test snapshot behavior with concurrent projection writes.


## Optional PostgreSQL performance evaluation

Separate approval is required. Use isolated synthetic accounts, equivalent authorization, ownership, freshness and response contracts, and the existing verification policy. Measure per-endpoint JDBC counts, rows/bytes, latency/plans, p50/p95/p99, throughput, DB CPU/I/O/pool load, concurrency, dataset and workload configuration. Approve workload and budgets from measured evidence; no speculative benchmark framework.

## Future consistency design

Evaluate coordinated maintenance against durable generation fencing only for an approved availability requirement. Stop protected reads, drain requests and coordinate all writers before reset/replay. Test failed drain, old terminating replica and interrupted replay; unsafe recovery stays unavailable. Generation requires trusted authority, atomic reset, snapshot binding and multi-replica visibility; never label old payload with a new generation. For strict client monotonicity establish comparable source revisions, epoch/reset semantics, issuer, resource scope, validation and wait/unavailable behavior. Raw timestamps, UUIDs and cross-partition offsets are not account revisions.


## Future external phases

Phase 3: pinned controlled Gateway lab, host/method/path allowlists, attachment RBAC, actual CNI and per-proxy rate-limit checks. Phase 4: approved issuer/profile, JWKS behavior, principal mapping and explicit opaque retirement. Phase 5: prove certificate binding, metadata sanitation and Gateway-specific backend identity before implementation; reject direct and legacy bypasses. Phase 6: integrate failures, rotation, restoration and multi-replica evidence. Resolve dependent open decisions and obtain approval before work.


## Future external acceptance

Use actual HTTP filters and PostgreSQL integration, not controller-only tests. Apply [L0–L3 acceptance](../verification/local-production-like-certification.md) and [deployment preflight](../development/development-workflow.md#deployment-tests). Each future phase must establish its own security contract before integration.

- Gateway: host/method/path normalization, attachment RBAC, CNI denial, trusted identity rate-limit key and 429 behavior.
- OAuth: issuer/profile/claims, JWKS failure and rotation, identity uniqueness, no verifier downgrade and retirement of the weaker mode.
- TLS: new, established and resumed connections, all serving replicas, revocation propagation, bounded rotation, old token/replacement certificate mismatch, forged metadata and unauthorized backend identities.
- Policy lifecycle: coherent validated snapshots, explicit effective revocation/in-flight boundary, failed rollout and rollback without restoring revoked access, independent emergency isolation; no assumed hard SLA.
- Snapshot/revision: atomic PostgreSQL rollback, concurrent read/write consistency, reset/replay and approved client revision floor across replicas. Preserve actual downstream trading isolation.
