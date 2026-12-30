# ADR-0022: Environment-specific Matching topology and derived capacity

Status: Accepted. Source implementation is tracked by #413 and its child issues;
complete Local acceptance and independent review remain separate gates.

[ADR-0023](0023-native-matching-lifecycle-and-kafka-recovery.md) supersedes only
the Lease and PVC persisted-format requirements. R02 (#423) is accepted;
R03 lifecycle and complete Local deployment acceptance remain pending.
The fixed topology and capacity policy remain.

Supersedes only the topology and capacity decisions in [ADR-0018](0018-single-five-owner-topology-and-market-data-service.md).
Retain its single source-backed Market Data Service and all applicable correctness and security contracts.

## Decision

Use one Matching implementation with five fixed owners and five partitions in each Matching topic
in Local, and fifteen owners and fifteen partitions in each topic in Staging and Production.
Separate deployment topology from capacity policy; support these two dimensions only, without
arbitrary repartitioning, online resizing or legacy named capacity profiles.
Runtime configuration accepts only `FIVE_PARTITIONS` and `FIFTEEN_PARTITIONS`.
The selected topology defines both Matching topic counts; duplicate Kafka
partition-count properties are retired. Actual broker metadata remains authoritative.
Keep topology, routing and capacity policy fixed for a Trading Session and ordinary recovery.
Validate actual Kafka topology, Artifact routing, owner ordinal and Open Barrier consistently
at the existing authority boundaries.

Derive each owner's Order Book count from its validated Market Reference Artifact assignments.
Retire fixed 400/150 book limits and the Artifact's independent maximum-instruments capacity policy.
Keep the per-book resting-order limit configurable, defaulting to 1,024 per side in every environment.
Preallocate Order Book storage and derive Core Event, Output Ring and pending publication capacities
from the actual assignments and order limit, preserving complete command output and Close Barrier
coverage. Keep independently necessary input capacity configurable, defaulting to 1,024 slots.
Use checked arithmetic and native C++20 facilities; do not allocate or resize Order Books on the
matching hot path. Reject invalid capacity or failed initialization before readiness. Kubernetes
memory limits remain resource constraints, not business capacity authority. Do not introduce a custom
memory estimator or automatically reduce business capacity in response to available RAM.

Keep Distinct Command Capacity independent and configurable per owner: default 1,000,000 in Local
and 10,000,000 in Staging and Production. Retain session-wide command identity and fingerprint
tracking, conflict detection and fail-closed exhaustion without TTL or eviction. These defaults are
not measured production capacity guarantees.

## Verification and scope

Local remains the sole deployed acceptance environment, using the existing L0-L3 policy.
Verify both topology dimensions with applicable unit, compile/static and manifest checks; no live
fifteen-owner Kafka, Kubernetes, recovery, capacity or performance certification is required now.
Report Staging/Production live behavior as unverified; do not deploy externally. Preserve current
session state and historical Artifact provenance; no compatibility adapters or unauthorized resets.

The previous single five-owner restriction simplified deployment but excluded required environments.
Restoring two fixed topology dimensions with derived capacity preserves one runtime without restoring
the retired Market Data architecture or maintaining duplicated fixed capacity tables.
