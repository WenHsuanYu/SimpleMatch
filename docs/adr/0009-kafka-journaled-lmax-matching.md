# Use Kafka-journaled native single-writer Matching

Status: accepted.

[ADR-0023](0023-native-matching-lifecycle-and-kafka-recovery.md) supersedes the PVC
baseline and mandatory process handover drain design. R02 (#423) is accepted;
remaining R03 lifecycle and complete Local deployment acceptance are pending.
Retain deterministic replay and atomic publication.

Later publication requirement: ADR-0012 supersedes the Phase 1 decision
below to defer Kafka transactions. Matching atomically publishes each
command's complete output set and its source next-offset within Kafka.
Retire the non-transactional Matching publication mode under ADR-0007;
test fixtures may independently seed the source journal, but are not
Matching publication adapters. Single-writer Matching, dual SPSC, original
source offsets and deterministic replay remain required.

## Context

Before this decision, the repository had a small native foundation for routing and quarantine
at ingress. It had no order book, Kafka runtime, deterministic recovery, or execution publisher.
An earlier proposal placed a local fsynced command/result journal in the Matching hot path.
That journal would add disk latency and duplicate durability that the partitioned, replicated
input log already provides.

The target must preserve deterministic price-time behavior. It must keep network and storage I/O
outside the single-core Matching path.

## Decision

Each `matching-N` explicitly owns `matching.commands` partition `N`. That Kafka partition is the
authoritative, durable, ordered input journal. A `TRADING_DAY_OPEN_BARRIER` defines the daily replay
baseline. A `TRADING_DAY_CLOSE_BARRIER` deterministically expires ROD orders and closes the partition.
There is no local durable recovery locator. Kafka remains authoritative.

The native C++ process uses an LMAX-style layout. Each preallocated ring has a single producer and
a single consumer (SPSC):

```text
Kafka ingress -> preallocated SPSC input ring -> single Matching core
              -> preallocated SPSC output ring -> Kafka publisher/coordinator
```

The two-direction topology remains unchanged. The production SPSC rings now
use the C++20 Disruptor sequencer and ring implementation described in
[ADR 0024](0024-native-disruptor-sequencing.md). The previous standalone
`BoundedSpscRing` implementation is retired.

The core owns every mutable order book in its partition. It uses no locks, network I/O, disk I/O,
or allocation after warmup. Rings never drop records, overwrite records, or expand. Ingress pauses
when the input ring is full. The core waits when the output ring is full. Sustained high occupancy
triggers Gateway backpressure.

The threaded ingress driver retains at most one already-polled record that cannot yet be admitted.
It retries that record before polling another one, while the publication side continues to drain
and acknowledge accepted commands. A retained, unadmitted record does not advance the commit
watermark and remains recoverable from Kafka after shutdown or ownership loss.
Under ADR-0023, ordinary SIGTERM stops intake and readiness and terminates resources
without requiring pending commands to commit. A later process recovers from Kafka
after normal termination, SIGKILL or terminal producer failure. Trading Session
Close remains a separate ordered business command with its completion guarantees.

The publisher enables Kafka idempotence and `acks=all`. Under ADR-0012,
Produce ACKs alone do not complete a live command. The entire ordered
output set (including zero outputs) and source next-offset commit in one
transaction. Only confirmed commit advances local publication completion.
An uncertain commit stops that incarnation; recovery uses the Broker's
stable committed next-offset. Downstream inboxes remain required.

After transaction initialization, Kafka's stable committed-next offset C defines the
exclusive recovery range [0,C). Verify the retained Open Barrier at physical offset zero
for C > 0, then replay exactly that range without republishing historical outputs. Later
duplicate Open Barriers are not new replay anchors. Explicit C = 0 is an empty recovery
range awaiting the Open Barrier, not readiness. Missing or invalid offsets, retained
input, or pinned identity fail closed; no offset reset, fallback, local locator or
checkpoint is allowed.

Recovery checks the stable boundary before replay, verifies end-of-input processing
and contiguous completion, restores the local input ledger acknowledgment, then seeks
to C and rechecks the stable boundary before live processing. A per-command writer
callback reports completion or stop only; it cannot declare the entire recovery successful.
Periodic order-book snapshots remain deferred unless full-day replay misses the
accepted recovery service-level objective (SLO).

Each command has a stable `commandId`. The core assigns `outputIndex` across all outputs and
`matchIndex` across trade outputs. Event and trade identities derive deterministically from the
trading session, partition, command, and corresponding index. The event type is not part of
`eventId`. Consumers store a SHA-256 of the exact bytes in each Kafka record value. The same
identity with different bytes is a deterministic violation, not a second event.

One trading session pins the Matching binary, algorithm version, event schema, and identity
version. A pod restart uses the same image digest. Upgrades occur only at a later Open Barrier.

## Consequences

PostgreSQL does not recover the order book. Matching never writes PostgreSQL. Asynchronous
consumers own permanent trade storage. Kafka retention, broker durability, replay tests, command
deduplication capacity, and deterministic binary deployment become correctness requirements.

Measure core latency and Kafka end-to-end latency separately. Microsecond-level latency is a
design target. Do not claim production latency before the benchmark and recovery certification
pass.

## Considered options

- This decision rejects a local fsync journal for each command. It duplicates Kafka durability and
  adds storage I/O to the latency-sensitive path.
- Phase 1 originally deferred Kafka transactions and used independent
  output ACKs and contiguous source commits. ADR-0012 supersedes that
  approach; it is not a second supported Matching publication mode.
- This decision defers periodic order-book snapshots until full-day replay shows that they are
  necessary.
- This decision rejects Java/JNI Matching. It selects a native C++ implementation with preallocated
  rings and one owner of mutable state.
