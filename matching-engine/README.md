# Matching Engine — current contract and pending decisions

This is the service-owned entry point for Native Matching behavior. The authoritative
implementation is `matching-engine/include/` and `matching-engine/src/`;
`GLOSSARY.md` defines publication and ownership terms. The description below
separates source contracts from accepted but unfinished changes and execution
evidence. It does **not** claim current-source complete Local certification.

## Execution authority

- Under the accepted ADR-0023 target, normal StatefulSet/Kubelet lifecycle
  protects fixed-partition process exclusivity; a stable Kafka transactional ID
  provides producer fencing. Matching needs no Lease, ownership RBAC or API token.
  Readiness cannot be inferred from a Pod existing or manual assignment alone.
  R03 and complete Local deployment acceptance remain pending.
- Matching is a single writer over deterministic per-instrument order books.
  The writer binds to one CPU from its kernel-reported effective affinity
  mask at startup; failure to bind prevents the startup gate from opening.
  Two preallocated SPSC data channels separate Kafka command ingress from
  ordered Matching output; the completion callback channel is not an additional
  Matching data ring. The hot path does not perform Kafka, PostgreSQL, or
  Kubernetes I/O.
- An accepted command is identified by its pinned session, physical partition,
  command identity and payload. An exact duplicate can complete the input
  journal without executing a duplicate business effect; a conflicting duplicate,
  offset gap, invalid session, terminal runtime failure or missing recovery history must
  fail closed. Open/Close Barriers are ordered per-partition commands.
- Publication is separate from execution. A command's complete output frame,
  including a zero-business-event completion, must be accounted for before
  its contiguous input offset can advance. Producer acknowledgements and
  replay identity must not be confused with downstream PostgreSQL commits.
  Recovery uses the stable committed-next offset C in the shared Matching group,
  not a local durable locator. For C > 0, verify the offset-zero Open Barrier and
  replay [0,C) without republishing outputs, restore contiguous completion, seek
  to C and recheck the stable boundary. Explicit C = 0 awaits the Open Barrier;
  missing or invalid offsets and retained history fail closed. Uncommitted or
  aborted outputs are not `read_committed`-visible. Unknown transaction outcomes fail closed, and
  durable downstream consumers remain idempotent.
- Fatal or uncertain producer outcomes stop the incarnation irreversibly.
  SIGTERM stops intake and readiness without requiring pending-command commit
  before exit; Trading Session Close retains its separate business completion.
  Recovery uses the same Kafka path after normal termination, SIGKILL or failure.
  Never reset offsets, discard durable dependency data, reroute the partition,
  or force replacement while predecessor termination is unknown.
  Healthy owner replacement alone does not revoke Gateway OPEN. Actual pause,
  interruption or Gateway restart requires explicit OPEN after reconciliation and readiness.

## Ordering, critical-path latency, and acceptance boundary

**Deterministic ordering:** The approved Market Reference Artifact
assigns each eligible instrument to one physical command partition for the
trading session. The single writer preserves its per-instrument price/time order;
the ingress and publication SPSC channels do not permit a second Matching writer.
Kafka and gRPC adapters, PostgreSQL, publication ACKs
and downstream consumers stay outside the order-book decision loop.
The first successful FIX acknowledgement follows Risk's durable admission,
**not** Matching completion or eventual downstream convergence.
Complete outputs and source next offset commit atomically in Kafka after the required
produce acknowledgements. Only a contiguous completion watermark may advance.

**Latency certification:** Microsecond-class native-core
latency is an architectural objective, not an established numeric percentile
SLO. A performance claim requires pinned hardware, workload, SPSC ring
capacities, CPU scheduling and environment-specific benchmark evidence.
Neither these hot-path boundaries nor a component benchmark proves the
atomic Kafka publication and process-replacement safety requirements.

## Topology and deployment contracts

ADR-0022 selects five physical command/event partitions in Local and fifteen
in Staging/Production. Each owner preallocates Order Books for its actual
validated Artifact assignments, including zero assignments. The independent
per-side resting limit, input capacity and distinct-command limit are fixed
for the session through the deployment's immutable session configuration.
Complete output capacity derives from the assigned book count and resting
limit, with checked arithmetic and a separate end-of-input marker slot.
The runtime validates both Kafka topic partition counts before readiness.
Preserve deterministic journal bytes, exact EventID derivation, terminal
fail-closed controls, single writer, output completion and input offset ordering.

Distinct-command capacity includes barriers. Once exhausted, a new distinct
Close Barrier also fails closed; identical replayed commands retain their
existing deduplication semantics.

Retain the two-SPSC implementation. Stronger cross-owner fencing or one-ring
alternatives require separate authorization and independent verification.
PostgreSQL is not the Matching input journal.

## Verification boundary

Use `matching-engine/tests/`, `tests/kubernetes/`,
`tests/e2e/`, the selected disposable Local manifest,
and the Local verification runbook to identify the exact
source-aligned assertion. Component CTest, syntax checks or historic
broker runs do not alone establish deployed owner fencing, Kafka
broker-restart behavior, five-owner continuity, memory safety or
complete Local acceptance. The outstanding requirements stay tracked by owning
GitHub Issues and the **uncompleted** ADRs in `docs/adr/`.
