# Matching Engine — current contract and pending decisions

This is the service-owned entry point for Native Matching behavior. The authoritative
implementation is `matching-engine/include/` and `matching-engine/src/`;
`GLOSSARY.md` defines publication and ownership terms. The description below
separates source contracts from accepted but unfinished changes and execution
evidence. It does **not** claim current-source complete Local certification.

## CURRENT — execution authority

- One process incarnation may act only on its explicitly assigned partition after
  obtaining its valid ownership permit. A Kubernetes Lease is a necessary local
  permission check, not by itself a broker-side fencing guarantee. Readiness
  cannot be inferred from a Pod existing or an ordinary consumer-group assignment.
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
  offset gap, invalid session, ownership loss or missing recovery history must
  fail closed. Open/Close Barriers are ordered per-partition commands.
- Publication is separate from execution. A command's complete output frame,
  including a zero-business-event completion, must be accounted for before
  its contiguous input offset can advance. Producer acknowledgements and
  replay identity must not be confused with downstream PostgreSQL commits.
  Recovery uses stable committed-next; uncommitted or aborted outputs are not
  `read_committed`-visible. Unknown transaction outcomes fail closed, and
  durable downstream consumers remain idempotent.
- A failed Lease renewal fences further local processing. Reacquisition,
  recovery from the retained journal, active source identity and the
  required readiness checks precede an operator-mediated trading reopen.
  Never reset offsets, delete a Lease/PVC or reroute the partition to bypass
  ownership and replay proof.

## Ordering, critical-path latency, and acceptance boundary

**Deterministic ordering:** The approved Market Reference Artifact
assigns each eligible instrument to one physical command partition for the
trading session. The single writer preserves its per-instrument price/time order;
the ingress and publication SPSC channels do not permit a second Matching writer.
Kafka and gRPC adapters, PostgreSQL, Kubernetes Lease calls, publication ACKs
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
atomic Kafka publication and stronger cross-owner fencing requirements.

## Topology and deployment contracts

ADR-0018 selects **one five-owner topology**, 400 instrument Order Books per
owner and five physical command/event partitions. All Matching contracts,
Open Barrier fixtures and startup tests use this topology. Preserve
deterministic journal bytes, exact EventID derivation, Lease fail-closed,
single writer, output completion and input offset ordering.

Retain the two-SPSC implementation. Stronger cross-owner fencing or one-ring
alternatives require separate authorization and independent verification.
PostgreSQL is not the Matching input journal.

## Verification boundary

Use `matching-engine/tests/`, `tools/kubernetes-tests/`,
`tools/risk-matching-e2e-verifier/`, the selected disposable Local manifest,
and the Local verification runbook to identify the exact
source-aligned assertion. Component CTest, syntax checks or historic
broker runs do not alone establish deployed owner fencing, Kafka
broker-restart behavior, five-owner continuity, memory safety or
complete Local acceptance. The outstanding requirements stay tracked by owning
GitHub Issues and the **uncompleted** ADRs in `docs/adr/`.
