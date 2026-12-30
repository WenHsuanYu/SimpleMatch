# Environment-specific Matching topology and derived capacity

## Problem Statement

ADR-0018 retired fifteen-partition support and coupled topology to fixed 400/150 Order Book limits. The second subtractive cleanup batch exposed stale Kafka configuration and failing manifest assertions. The owner has explicitly restored Staging/Production fifteen-partition support and startup-derived capacity as requirements. ADR-0022 records the approved replacement design, not completed implementation.

## Solution

Maintain one Matching runtime, with Local five fixed Matching Owners and five partitions in each Matching topic, and Staging/Production fifteen. Derive Order Book storage and dependent buffers from the validated daily Market Reference Artifact assignments and configurable business limits. Preserve session-pinned routing, fixed ownership, deterministic replay, atomic Kafka publication and Gateway admission. Local is the sole live acceptance environment.

[ADR-0023](../adr/0023-native-matching-lifecycle-and-kafka-recovery.md) supersedes
the historical Lease, ownership RBAC, predecessor attestation and self-fencing
requirements below. Normal StatefulSet/Kubelet lifecycle, Kafka producer fencing
and independent terminal controls apply; healthy owner replacement alone does not
revoke OPEN. After actual pause/interruption or Gateway restart, manual OPEN
requires authoritative reconciliation and readiness.

## User Stories

1. As a Local operator, I want five owners and five partitions in each Matching topic so that the existing bounded workload remains viable.
2. As a Staging operator, I want fifteen owners and fifteen partitions in each Matching topic so that the target configuration is supported.
3. As a Production operator, I want the same fifteen-partition contract without a separate runtime.
4. As a maintainer, I want topology independent of capacity so that instrument growth does not require renaming profiles.
5. As a Market Reference operator, I want deterministic and complete routing without fixed 400/150 book limits.
6. As a Risk developer, I want commands routed by the approved Artifact to the correct owner.
7. As a Matching owner, I want actual assigned instruments to determine Order Book storage.
8. As an operator, I want resting-order capacity per Book side configurable, default 1,024 in all environments.
9. As a Native developer, I want derived Core Event, Output Ring and pending publication capacities to cover worst-case complete command output and Close Barrier.
10. As an operator, I want independently configurable input capacity, default 1,024.
11. As an operator, I want configurable Distinct Command Capacity per owner, default 1,000,000 Local and 10,000,000 Staging/Production.
12. As a recovery engineer, I want command identities retained after orders leave the Book.
13. As a safety reviewer, I want identity conflicts and deduplication exhaustion to fail closed without eviction or TTL.
14. As a Native operator, I want invalid capacity, overflow and failed allocation to prevent readiness.
15. As an operator, I want memory limits to constrain resources rather than silently change business capacity.
16. As a performance engineer, I want preallocated Order Books without hot-path resizing.
17. As a Kubernetes operator, I want replicas, ordinals, precreated Leases and narrow RBAC to agree.
18. As a Kafka operator, I want both Matching topic counts validated against the expected topology.
19. As a Gateway operator, I want admission to depend on the complete expected owner set and authoritative readiness/reconciliation.
20. As a session operator, I want ordinary replay and Open Barrier to retain the pinned topology, routing and capacity.
21. As a downstream developer, I want the selected physical partition range recognized without weakening durable consumption.
22. As a maintainer, I want redundant settings removed only once current requirements are preserved.
23. As a reviewer, I want unrelated second-batch cleanup independently verified and isolated.
24. As a verification engineer, I want existing decisive tests and Local L0–L3 acceptance reused.
25. As workstation owner, I want offline fifteen-partition checks without a fifteen-owner deployment.
26. As a maintainer, I want design, implementation and unverified production capacity clearly distinguished.

## Implementation Decisions

- ADR-0022 supersedes only topology/capacity in ADR-0018. Preserve the sole source-backed Market Data Service, PostgreSQL ownership, security, and independent consumer failure domains. Do not restore retired Projection/Streamer or CDC.
- Local=5; Staging/Production=15. One owner per partition; both Matching topics have equal count. Retire named profiles coupling topology to book limits. No arbitrary N framework, online repartitioning or scaling.
- Deployment-selected topology is the expected contract. Actual Kafka metadata, Artifact routing, owner ordinal/Lease and Open Barrier must agree at existing authority boundaries. Align Java and Native validation, deployment manifests, external Kafka provisioning requirements, producers, consumers and Gateway readiness. No new configuration generator or parallel verifier.
- Keep deterministic complete routing and immutable session assignments. Retire the fixed 400/150 owner book limit and independent maximum-instruments capacity policy from active Artifact contracts. Align active producers/consumers; preserve historical Artifact provenance and recovery state. No compatibility adapters or unauthorized reset.
- Native startup derives Book count from validated assignments. Preallocate Order Book storage with configurable resting orders per side (default 1,024). Derive Core Event, Output Ring and pending publication capacity from the actual complete output contract, including both sides of Close Barrier and end marker. Verify the existing output oracle before selecting formulas; use checked arithmetic and safe power-of-two rounding where required, native C++20 facilities. Input ring independently configurable, default 1,024, subject to structural constraints.
- Distinct Command Capacity independent and configurable per owner: Local 1,000,000; Staging/Production 10,000,000. Preserve session-wide identity/fingerprint tracking, duplicate/conflict detection, recovery reconstruction and fail-closed exhaustion. No TTL, eviction or automatic reduction. Review required barrier behavior at exhaustion without absorbing unrelated session-finalization work. Defaults are not measured capacity guarantees.
- Invalid configuration, arithmetic overflow or failed initialization allocation prevent readiness. Kubernetes memory limits constrain resources; no RAM-driven business capacity, custom memory estimator or allocator framework. Startup allocation does not guarantee freedom from later OOM. Distinguish book hot-path preallocation from command-tracking and other runtime allocations.
- Topology, routing and business capacity policy remain fixed during the Trading Session and ordinary recovery. Preserve fixed ordinal ownership, Kubelet-attested predecessor, Lease self-fencing, single writer/dual SPSC, atomic Kafka outputs and source next offset, read_committed, downstream durable commit-before-ACK, and manual Gateway OPEN after authoritative reconciliation. No cross-topology replay, unauthorized reset or new admission authority.
- Align active routing, session barriers, owner/progress checks, consumers, Native and deployment templates. Coordinate overlapping work with #376, #396 and #404 without absorbing unrelated deliverables or overwriting concurrent work.
- Second batch: isolate safe unrelated cleanup from topology changes; temporarily withdraw unfinished partition property/YAML and associated topology documentation changes to restore a coherent baseline as needed. Do not restore the all-environments-must-be-five validator as final design. Retain direct environment/security validation and redundant wrapper, metrics and test-only removals only after independent coverage is established. Do not delete failing manifest assertions merely to pass; update the decisive oracle with the replacement topology authority. Preserve first/third batch commits and unrelated GLOSSARY work. Verify and commit safe slices separately; retire redundant partition settings only once replacement authority is effective. No blanket revert.
- Align active context, ADR references, runtime configuration, deployment and verification documents with implemented behavior. ADR-0022 and glossary changes currently exist locally; include coherently. Local-only, ordinary commits <=500 changed lines, no push, no unauthorized worktree/branch or protected paths.

## Testing Decisions

- Extend existing Market Reference routing/Artifact unit tests (including StableRoutingAllocatorTest) for both dimensions, deterministic complete assignments and invalid/mismatched topology. No parallel validator.
- Extend existing Native core/capacity and replay coordinator tests (DeterministicMatchingCoreTest, MatchingCapacityEnvelopeTest, PartitionReplayCoordinatorTest) for derived capacity, configurable non-default limits, invalid/overflow inputs, complete Close Barrier output/end marker, bounded Book allocation, duplicate/conflict and exhaustion. Small representative fixtures for fifteen-partition logic; no ten-million-entry stress test or fifteen live owners.
- Extend ManifestSchemaTest for rendered Local/Staging/Production topology, both Matching topics' declared requirement, replicas, fixed ordinals, absence of retired Matching Lease/ownership RBAC/API token and recovery PVC, defaults and overrides. External templates verified offline, not broker availability. Replace retired YAML-specific assertions only after independent coverage of required topology exists.
- Run applicable Java owner tests/quality checks, Native CMake/CTest and existing static analysis. Preserve required Local real Kafka/PG/FIX/recovery evidence and existing spec-level L0–L3 policy, including representative five-owner Backend Acceptance, native outcomes and owned cleanup. No weakened gates or repeated full certification per ticket.
- Staging/Production require compile/static, focused unit and offline manifest evidence only. No live fifteen-owner Kafka, routing, ownership, capacity, recovery, deployment or performance certification. Live behavior and capacity UNVERIFIED, explicitly not a Spec blocker. Local deployment remains mandatory; no unauthorized cluster creation.
- Acceptance: safe second-batch changes independently reviewed; no stale fixed-five assumptions except intentional Local policy; both environment contracts verified offline; required Local L0–L3 pass; independent Standards/Spec review. Measure relevant Local allocation behavior with existing workload where required; do not infer production memory capacity.

## Out of Scope

External deployment, live fifteen-owner validation, production HA/performance certification, online topology change, arbitrary counts, dynamic Book resizing, RAM-driven business limits, custom allocators/planners/config generators/verifiers, deduplication TTL/eviction, retired Market Data architecture, compatibility adapters, unauthorized state reset, unrelated feature work, push, canonical cluster/registry changes, secret access, CI gate/deadline/runner changes.

## Further Notes

Owner approved Q1–Q12, with revised Q5 Local-only live acceptance and Q9 ten-million Staging/Production default. Inspected baseline session/377-independent-images at 76771d59 with existing second-batch WIP and uncommitted ADR-0022. Closed #341 is historical context, not a request to reopen it. Earlier retirement commits ef44bea0 and 1d03a568 explain the missing capability; do not blindly revert. The failed manifest assertion is evidence of inconsistent cleanup, not a deployed fifteen-partition runtime. Actual production memory capacity remains unmeasured.
