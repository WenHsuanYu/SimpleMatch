# Establish Matching command tracking before writer visibility

Status: **04B implemented** (tracking established before `input_ring_` submission in `PartitionReplayCoordinator::admit_distinct`); **04A deferred** (`CommandSession` refactor not implemented).

ADR-0023 supersedes the cross-process Lease permission contract and final
permission snapshot described below. Preserve tracking before writer visibility,
local terminal admission guards, atomic Kafka publication and the single-writer
invariant; do not replace the retired permission mechanism.

## Context and decision

Matching currently publishes a distinct command to its Input Ring before establishing all of its
local tracking. A later ledger rejection or tracking failure can leave the writer able to execute
an input whose ingress progress cannot be safely tracked. Normal bounded backpressure is not this
failure. First deepen the Coordinator with a private, value-owned CommandSession without changing
behavior (04A). Then require complete local tracking before the distinct command becomes visible
to the writer (04B).

Use sole-producer capacity preflight and reversible, caller-local tracking preparation. Prepare
all potentially throwing allocations before finalization; check ownership using the existing
permission contract, establish the ledger and related state, and release-publish through the
existing SPSC Ring. Ordinary cancellation before finalization must not consume input sequence
or journal progress. Duplicate commands retain a separate tracked acceptance path without a ring
publication or Core execution. After irreversible finalization begins, an unexpected failure is
terminal, not an ordinary retry.

## Considered options

- Preflight alone does not cover fingerprint or pending-input registration failures.
- Reversible preparation with existing containers plus SPSC preflight is selected. It avoids
  extra transport synchronization and preserves the single-producer proof.
- Generic cancellable Ring Claims or a new writer gate are rejected. Existing abandoned Claims
  deliberately publish poison slots; changing that contract would widen the failure model and
  verification scope.
- Moving broker polling, retry, or lifecycle policy into CommandSession is rejected. Recovery,
  Publication Lifecycle, Runtime, Driver, and ownership remain distinct authorities.

## Consequences and boundaries

This decision supplements [ADR 0009](0009-kafka-journaled-lmax-matching.md) and preserves
[ADR 0024](0024-native-disruptor-sequencing.md). The local acceptance invariant is not Kafka
durability, atomic Matching publication, or strict P0 ownership. It does not supersede
[ADR 0010](0010-fixed-matching-fleet-and-admission.md) or
[ADR 0012](0012-atomic-kafka-publication-with-downstream-convergence.md).
Preserve the current dual SPSC topology, atomic Kafka publication, deterministic replay, wire identities and ownership checks. A final permission snapshot does not serialize cross-node revocation with publication.

04A and 04B have independent baselines, regression/correctness gates, and review evidence.
The [design and acceptance specification](../plans/matching-command-session-and-admission-20261128.md)
records the confirmed decisions and the proof obligations. Neither slice is authorized for
implementation by this ADR alone.
