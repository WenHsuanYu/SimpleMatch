# Native C++ Disruptor sequencing for Matching

Status: accepted for the two-ring Native transport. Generic Disruptor
feature parity is optional research, **not** a Local acceptance gate.
Supplements ADR 0009.

[ADR-0023](0023-native-matching-lifecycle-and-kafka-recovery.md) supersedes
the historical Lease fencing requirement below; the transport invariants,
terminal failure controls and Kafka publication contracts remain.

(Renumbered from `0011` to `0024` to resolve the duplicate ADR number with
[`0011-local-production-like-certification-boundary.md`](0011-local-production-like-certification-boundary.md).)

## Problem and scope

ADR 0009 correctly requires a single owner of each mutable order book and two
preallocated, non-overwriting, single-producer/single-consumer (SPSC) directions.
The former `BoundedSpscRing` implemented a useful transport, but it was not a
complete LMAX Disruptor: it had no separately claimed/published sequence,
multi-producer sequencer, dependency barriers, multiple gating consumers,
or event-processor graph. The Supervisor also has a distinct multi-threaded
control-plane state machine; single-writer book ownership does not serialize
its failure, shutdown, and backpressure transitions.

## Required interfaces and invariants

1. A cache-line-separated, monotonic 64-bit `Sequence` begins at `-1` and
   carries an explicit release/acquire publication protocol. A bounded ring
   has power-of-two capacity, fixed storage, and no per-event allocation.
2. `SingleProducerSequencer` claims from exactly one producer. The multi-
   producer sequencer uses atomic claims and per-slot availability flags;
   a later published slot never exposes an earlier unpublished hole.
3. Claiming uses the minimum of all terminal consumer gating sequences.
   A slow terminal consumer prevents overwrites, even when fast consumers
   have already processed an event. No consumer may touch a recycled slot.
4. `SequenceBarrier` limits visible events by both publication and declared
   predecessor sequences. Fan-out and dependency chains must be testable
   without reading incomplete event data.
5. Wait strategies include busy spin, yielding, and a bounded blocking
   strategy. Halt and shutdown must release waiters without inventing events.
6. A batch processor advances its sequence only after a successful handler;
   an exception must fail closed and never acknowledge the failed event.
7. Producer slots are always published after successful initialization;
   construction failures must not create permanent sequence holes. C++
   ownership and exception guarantees are stricter than a Java object ring.
8. Kafka remains the authoritative ordered journal. Input sequence and
   output sequence are local, volatile transport cursors, not Kafka offsets
   or durable publication ACKs. No event byte, identity, replay,
   or publication-before-commit contract may change.

## Matching graph

```text
Kafka ingest/replay owner -> input sequencer -> single Matching writer
single Matching writer -> output sequencer -> publisher/coordinator
```

`MatchingRuntime` now owns two `DisruptorSpscChannel<T>` instances backed by
`RingBuffer<T, SingleProducerSequencer>`. Each channel owns its terminal
consumer `Sequence`. The consumer moves an event from the ring before it
releases that slot. `MatchingRuntime` preserves its public command, output,
and metrics interfaces without exposing a mutable raw ring to callers.

The two directional rings are a **Matching-specific topology**, not a
requirement of the Disruptor algorithm. For the existing single-ingress and
single-writer topology, single-producer sequencers are preferable to a
multi-producer CAS hot path. Multi-producer support is a reusable capability,
not authorization for multiple threads to call the current SPSC ingress.

## Alternative: one ring with dependent stages

The [LMAX Disruptor user guide](https://lmax-exchange.github.io/disruptor/user-guide/)
supports one ring with dependent event processors. A valid pipeline is:

```text
Kafka ingress producer -> command/result slot in one ring
                           -> Matching processor (matching_done)
                           -> Publishing processor (publisher_done)
                           -> Kafka delivery/ACK tracking (separate ledger)
```

The input producer must gate on the terminal `publisher_done` sequence.
The publisher must depend on `matching_done`. The Matching stage may update
its own slot only after it acquires the ingress publication. The publisher
may read those results only after it acquires `matching_done`. The ring must
keep the slot until the publisher copies all results to independently owned
pending-publication storage or completes their delivery. Neither stage may
keep a reference into an overwritten slot.

The prototype provides `RingBuffer::at_for_stage()` for the owning Matching
stage. This accessor checks only the slot's engagement. It does not establish
publication, exclusive ownership, or a consumer gate. Those conditions must
come from the caller's dependency graph and lifetime management. The
processor still exposes a read-only event reference by default.

The Matching Core emits a variable number of events per command, followed by one
`RuntimeEndOfInput` marker. A one-ring design would need independently owned bounded
output storage or must block the Core until publication completes. Keeping only a
reference to `Core::events()` is unsafe because the next command clears that storage.

An in-memory `publisher_done` cursor is not Kafka ACK or a committed transaction. All outputs and source progress must commit atomically before live publication completion.
No topology change from ADR 0009 is accepted. Keep both Disruptor SPSC
directions until a one-ring alternative demonstrates equivalent
correctness, memory bounds, and acceptable latency under source-aligned tests.

## Implementation status and safe use

The C++20 Disruptor implementation provides single- and multi-producer
sequencers, fixed rings, RAII claims, barriers, three wait modes, shared
failure state, and batch event processors. Focused tests exercise sequencing,
gating, fan-out, failure, and two-direction Matching. The production runtime
uses the two Disruptor SPSC channels (`input_ring_` and `output_ring_`).

The production Matching loop does not use the generic `BatchEventProcessor`
or `SequenceBarrier`. `MatchingRuntime::process_one()` owns Core execution
and frame admission. `MatchingRuntimeSupervisor` owns writer lifecycle and
failure handling without mirroring the Driver's data-plane backpressure.
The generic Disruptor graph functions remain available
for other topologies, but they do not replace these application contracts.
The Java Disruptor DSL is not part of the current Native runtime.

Callers must keep consumer `Sequence` objects alive until the owning ring is
destroyed. They must also keep rings alive until all claims and processors
finish. `RingBuffer::at()`, `at_for_stage()`, and `has_event()` do not synchronize an arbitrary
reader. A caller must first observe publication with acquire semantics and
must hold a live consumer gate until it finishes reading that slot.

All dependent barriers must share one `PipelineFailure` object. Each processor
reports failure through its own barrier, without a separate failure binding.
The barrier constructor permits omission for independent pipelines. A shared
failure stops subsequent event processing when a processor observes it. A
failure can race with an acknowledgement already in progress. This module
does not provide a global atomic failure-and-acknowledgement transaction.

The actual `MatchingRuntime` tests cover command and event identity,
framing and backpressure; the generic sequencing tests cover terminal
gating and dependent-stage ordering. `MatchingRuntime` checks capacity for
the maximum Core event burst and its end marker **before** it consumes a
command or mutates the order book. An insufficient output capacity retains
the unread input and returns ordinary backpressure, not terminal failure.
`available_to_write()` is stable against new claims only for a single owning
producer. It is advisory when several producers claim concurrently. An input
consumer sequence records in-memory progress, not Kafka publication ACK or
offset commit.

Capacity checks also stop at the final signed 64-bit sequence number. The
sequencer does not wrap its absolute sequence ID or reuse a negative ID.

Preserve `RuntimeEndOfInput`, pre-mutation burst admission, one producer per
direction, Kafka publication, deterministic event bytes, replay,
and recovery. Generic Disruptor parity research (batch claims,
dependency graph lifecycle, consumer-access guarantees and bounded TSan
stress) is not a prerequisite for five-owner Local certification.

## Verification and adoption gates

- RED/GREEN public-interface tests for wraparound, slow-consumer gating,
  multi-producer out-of-order publication, fan-out, dependency barriers,
  wait/halt, and failed event handling.
- Native and sanitizer CTest; bounded concurrency stress and ThreadSanitizer
  when a compatible build is available. Do not infer absence of data races
  from ASan/UBSan alone.
- Verify Artifact-derived Order Book capacity independently (see [ADR-0022](0022-environment-topology-and-derived-capacity.md)). Preserve deterministic
  event bytes, replay and the atomic Kafka publication contract in ADR-0012.
- Production uses two Disruptor SPSC rings. Performance parity requires
  actual benchmarks; applicable Local acceptance follows the
  [L0–L3 policy](../verification/local-production-like-certification.md#spec-level-acceptance-policy).

## Remaining decision

The project retains ADR 0009's two-direction SPSC topology with C++20
Disruptor sequencing. Expanding production to a multi-consumer dependency
graph requires a separate design decision on terminal consumer gates.
The generic primitives must not silently introduce a new Kafka delivery or
transactional boundary.

## Kafka publication ownership
The Driver services the transactional librdkafka producer from one caller
thread. The atomic publisher verifies delivery count and errors for the
complete command; it does not maintain a per-event completion channel.
Delivery ACKs and ring consumer sequences are not transaction confirmation.
The former per-event callback channel belongs to the retired Phase 1
publication model.
