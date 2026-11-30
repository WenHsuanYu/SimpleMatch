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
  A crash before the input offset is committed can replay identical outputs;
  durable consumers must deduplicate.
- A failed Lease renewal fences further local processing. Reacquisition,
  recovery from the retained journal, active source identity and the
  required readiness checks precede an operator-mediated trading reopen.
  Never reset offsets, delete a Lease/PVC or reroute the partition to bypass
  ownership and replay proof.

## Ordering, critical-path latency, and acceptance boundary

**CURRENT — deterministic ordering:** The approved Market Reference Artifact
assigns each eligible instrument to one physical command partition for the
trading session. The single writer preserves its per-instrument price/time order;
the ingress and publication SPSC channels do not permit a second Matching writer.
Kafka and gRPC adapters, PostgreSQL, Kubernetes Lease calls, publication ACKs
and downstream consumers stay outside the order-book decision loop.
The first successful FIX acknowledgement follows Risk's durable admission,
**not** Matching completion or eventual downstream convergence.
An input offset cannot become completed ahead of its required output
acknowledgements, and only a contiguous completion watermark may advance.

**TARGET / UNVERIFIED — latency certification:** Microsecond-class native-core
latency is an architectural objective, not an established numeric percentile
SLO. A performance claim requires pinned hardware, workload, SPSC ring
capacities, CPU scheduling and environment-specific benchmark evidence.
Neither these hot-path boundaries nor a component benchmark proves the
unimplemented atomic Kafka publication and strict owner fencing requirements
of ADR-0012 and the active Matching L2 gates.

## TARGET — unfinished accepted ADR obligations

ADR-0018 selects **one five-owner topology**, 400 instrument Order Books per
owner and five physical command/event partitions across the eventual
project-wide source and configuration. `LOCAL_5_400` in the Local overlay is
not proof that `STANDARD_15_150` selectors in C++, Java, tests, artifacts and
other configuration have been removed. No Staging/Production deployment is
authorized by this documentation. The global retirement must preserve
deterministic journal bytes, exact EventID derivation, Lease fail-closed,
single writer, output completion and input offset ordering.

The Kafka publication atomicity/fencing candidates and one-ring Disruptor
research do **not** silently replace the presently selected two-SPSC
implementation. Their accepted decision/experimental limits remain in the
uncompleted ADRs and actual source; any activated implementation requires
independent source and real-broker evidence. ADR-0019's future PostgreSQL
bootstrap changes do not make PostgreSQL the Matching input journal.

## Verification boundary

Use `matching-engine/tests/`, `tools/kubernetes-tests/`,
`tools/risk-matching-e2e-verifier/`, the selected disposable Local manifest,
and `gradle/complete-verification.gradle.kts` to identify the exact
source-aligned assertion. Component CTest, syntax checks or historic
broker runs do not alone establish deployed owner fencing, Kafka
broker-restart behavior, five-owner continuity, memory safety or
clean `verifyAll`. The outstanding requirements stay tracked by owning
GitHub Issues and the **uncompleted** ADRs in `docs/adr/`.
