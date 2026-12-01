# Matching Kafka Transactions L2: proposed safety and compatibility contract

Status: **design / isolated broker verification; production implementation BLOCKED**.
Here, *production implementation* in the 2026-11-24 terminology means
integration into the normal authoritative Matching publisher, not execution
in a Staging/Production environment. The current Local certification remains
dependent on the applicable atomic-publication and strict-owner safety contracts;
the proposed L2-S/L2-F mechanisms are conditional research, not themselves
selected Local `verifyAll` steps. ADR-0018 replaces the original 15-owner
topology with one five-owner/400-book target.
Date: 2026-11-24. Base: master `0693ba515ce286754338b5df7beb58f4bdeb5021`
plus the existing uncommitted Lease and Market Data work. Owner selected L2
for **design, isolated validation and compatibility assessment before production
implementation**; selection is not authorization to silently weaken no-anomaly
requirements or replace the two SPSC rings. See
[`matching-kafka-transactions-l2-20261124.md`](../verification/archive/matching-kafka-transactions-l2-20261124.md)
for broker evidence.

## Goals and explicit non-goals

Required: one logical owner per command partition; deterministic replay;
every completed command has its entire 0..N event set and its next input
offset atomically committed; no externally visible partial transaction;
no stale-owner committed output, offset regression, unintended duplicate
trades, lost records, order inversion, or recovery divergence. For the Kafka
component, `read_committed` visibility is the appropriate invariant: aborted
records still exist physically. PostgreSQL/FIX exactly-once remains an
**independent**, idempotent-delivery proof obligation.

Preserve `MatchingRuntime`, single writer, **both Input and Output SPSC rings**,
existing Event ID / Trade ID hash preimages, deterministic `trading_session_id`,
Kubernetes Lease 5-second BOOTTIME deadline, fail-closed policy, and existing
CI. Do not touch live kind, canonical registry or secrets. No full production
topology is necessary for one-partition correctness experiments.

## Existing seams and migration impact

**C++ API-only continuation (2026-11-24):** The owner subsequently
requested migration from librdkafka C `rdkafka.h` to its C++
`rdkafkacpp.h` API. That migration is implemented and native
broker-tested independently; see
[`matching-kafka-cpp-api-migration-20261124.md`](../verification/archive/matching-kafka-cpp-api-migration-20261124.md).
The following ownership and transaction concerns remain unchanged.
Earlier C-function names in the original design refer to pre-migration
behavior, not to still-active C calls.

- `rdkafka_runtime_adapter.cpp:149-237`: direct consumer
  `RdKafka::KafkaConsumer::assign()`, `group.id`, and independent
  `KafkaConsumer::commitSync()`.
  **No joined consumer generation** is established. Its committed offset is
  currently the recovery authority.
- `rdkafka_runtime_adapter.cpp:426-563`: idempotent
  `RdKafka::Producer` (C++ wrapper),
  `acks=all`, async delivery reports; no transactional identity, begin,
  send offsets or commit/abort transaction. Async produce ACK establishes
  record append, **not transaction visibility**.
- `matching_partition_runtime_driver.cpp:120-168,273-348`: publish
  pending events, mark delivery completion, then separately commit next
  offset. `ExternalEffectPermit` is local admission, not a broker fence.
- `partition_replay_coordinator.cpp:453-518,594-705`: EOI-complete
  command creates 0..N outputs; ledger advances only after outputs are
  acknowledged. One command/offset is the initial *bounded transaction unit*.
- `matching_partition_runtime_driver.cpp:203-270` +
  `partition_replay_coordinator.cpp:794-846`: retained replay suppresses
  outputs through a provided baseline, then seeks to baseline+1.
  A **Kafka committed-next K ahead of PVC baseline committed-last P**
  must be reconciled by replaying without publication through K-1,
  validating retained input and identity, then seeking K. Replaying only
  through P would republish already committed Kafka events.
- `matching_main.cpp:431-450,464-504,541-545`: Lease first, then
  publisher construction, Driver startup and PVC save. A remote transaction
  commit and local PVC rename are not one atomic transaction. PVC is a
  reconstructible checkpoint hint, never an offset authority that can
  override committed Kafka state.

## Proposed transactional boundary (conditional, not yet implementable)

Stable `transactional.id` must be fixed across holders and trading days
for the same physical cluster/deployment + output topic + partition. It
must **not** embed Pod UID, Lease `resourceVersion`, or trading day; doing
so creates a second unfenced producer identity after turnover. Identity
reuse across unrelated clusters must be prevented by a validated namespace.
The ID must remain valid within the broker's transaction-ID expiration
policy; epoch lifetime and recovery assumptions must be measured.

For each command input offset O, after full Matching EOI and the expected
outputs are known:

1. Confirm current Lease/Permit and Kafka consumer assignment/generation;
   refuse if uncertain or self-fenced.
2. Begin a transaction on a **successfully initialized, validated** producer.
3. Produce the complete ordered output set for O, including the zero-output
   case; await all delivery results. No subsequent command's outputs may
   enter this transaction unless a separately proven contiguous batch
   protocol is enabled.
4. Send **next input offset O+1** to the transaction using the CURRENT
   *actual joined group generation/member metadata* and no independent
   `rd_kafka_commit()`.
5. Commit transaction. **Only after confirmed commit** may the Coordinator
   acknowledge the input offset and advance the local PVC baseline. Delivery
   callbacks cannot independently establish committed visibility.
6. On abortable failure, abort and **reconstruct matching core + pending
   publication state** from the last broker-committed checkpoint before
   consuming more commands; Kafka seek alone does not rewind the core.
   On fatal fencing, fail closed; never reinitialize a revoked producer.
   On ambiguous commit completion, preserve the same transaction state,
   retry only the API's documented safe operation or close and recover
   from Kafka authoritative offset; never unilaterally publish another copy.

An API seam could expose a move-only RAII transaction session with explicit
states `UNINITIALIZED -> READY -> OPEN -> STAGED -> COMMITTING ->
COMMITTED`, `ABORTING -> ABORTED`, `FENCED/FAILED`. The core and
Coordinator should not own Kafka handles. No Permit lock should be held
over network I/O; `noexcept` destruction must not pretend to complete
an ambiguous remote commit. Existing callback contexts must outlive the
producer flush/destroy sequence. Before any eventual C++ modification,
review Jason Turner C++20/Google ownership, RAII and allocation/latency
trade-offs; run RED->GREEN and independent code review.

## Critical finding: transactional epoch is NOT Lease ownership

Kafka's epoch advances in **broker arrival order** of `InitProducerId`,
not in Kubernetes Lease generation order:

```text
A: old Lease Permit granted, then pause BEFORE first initTransactions RPC
B: observe 15s+certified margin, conditional Lease CAS takeover
B: initTransactions(id) -> epoch e+1; commit B event and group next=4
A: resume delayed initTransactions(id) -> epoch e+2, fencing B
A: with only manual group metadata, commit old event and group next=2
```

The isolated 2026-11-24 real Kafka broker accepted this exact *logical
operation ordering* and returned persisted group offset 2. The prototype
delayed the **invocation** of A's first `initTransactions`, not a
mid-wire message with a proxy. This suffices to show that stable
`transactional.id` **alone cannot certify strict Lease-aligned
ordering**. Even if A checks its now-expired local Permit after the
late init and refuses output, it has already fenced B and degraded
availability. A check-before-init, check-after-init or local mutex
cannot serialize an arbitrarily paused remote initialization across Pods.

**This is an architecture decision blocker, not a safe value to hide behind
a longer Lease margin.** Do not enable automatic L2 handover until
an authoritative *server-enforced* initialization/transaction admission
protocol or an independently certified old-process/broker quiescence
mechanism is selected and demonstrated. A valid client-provided epoch
header or Kubernetes RV is not enforced by an unmodified Kafka broker.

## Consumer generation: effective but not sufficient

The isolated broker rejected stale `ConsumerGroupMetadata` generation 1
after generation 2 joined, with `CommitFailedException`; the committed
offset remained 4. This is distinct from current manual `rd_kafka_assign`
with `group.id` but no JoinGroup generation, where transactional offset
commit with ID-only metadata **succeeded and regressed 4 to 2**.

Important negative control: a generation-2 member with **no assignment**
to the single partition still successfully sent offset 4 to the transaction.
The group coordinator validated membership/generation, not this
application's fixed-partition assignment intent. Application admission
must independently verify assignment and expected partition.

For actual KIP-447 group fencing, a current `ConsumerGroupMetadata` must
be obtained from a genuinely joined consumer and validated through
rebalance/lost-assignment transitions. Switching from manual assignment
to `subscribe()` is **not** a drop-in change: at the original 2026-11-24
design baseline, 15 partition-specific groups each manually owned one of
15 partitions. The currently selected Local topology is five owners/five
physical partitions under ADR-0018; neither count changes the fixed-partition
ownership invariant. A subscriber to the entire `matching.commands` topic
may be assigned other partitions. A suitable
assignment/rebalance protocol that preserves fixed partition identity
needs a separate, small design and isolation test.

## Downstream compatibility gates

At the 2026-11-24 baseline, `Query` already specified
`spring.kafka.consumer.properties.isolation.level: read_committed`.
Persistence, Account, QuickFIX Gateway and the **legacy** Market Data
Projection consumer also specified it in their `application.yaml`;
their Spring Boot tests checked the effective `ConsumerFactory` configuration.
The accepted Local UMD successor has its own raw-byte
`UnifiedRawKafkaConsumers` `read_committed` configuration and stricter
physical-offset/provenance obligations (see the later P4 addendum).
None of these source configurations alone proves deployed broker visibility
or compatibility with aborted/control-record gaps.

`FinalMatchingEventFixDeliveryApplicationService.java:28-38` and
Persistence advance progress even after an Inbox duplicate. Their
`FinalFixDeliveryProgressStore` and `MatchingConsumerProgressStore`
SQL now update only when the incoming offset is strictly greater.
Independent real PostgreSQL RED→GREEN regressions confirm replays of
an older duplicate M<N cannot lower persisted N, without new FIX
intents or matching facts. This **does not** resolve Broker Consumer
Group Offset regressions, visibility-aware physical gaps, or volatile
Market Data retry durability; those remain separate P4 gates.

Kafka transactions cannot atomically include PostgreSQL writes,
database outbox relay, or an external FIX socket; verify downstream
idempotency, replay ordering and session reconciliation separately.

## Candidate designs for the remaining L2 ownership gap

The following alternatives are **investigation candidates**, not certified
implementations or authorization to change topology:

1. **L2-G: Kafka consumer-group generation as the authoritative
   data-plane commit fence.** Make the command consumer a *real* group
   member and obtain current generation/member metadata. Refuse to
   process unless the *expected command partition* is assigned, on
   every rebalance and transaction entry. All output requires a
   successful transactional commit of that command offset using the
   current metadata. A late stale producer init may still fence B,
   but a stale group generation cannot commit visible output or
   offsets. **Open proof issue:** a stale process may rejoin with a
   *new* valid generation, potentially gain assignment or fence B.
   Require immediate Lease revalidation **after** group join and
   transaction initialization, precise revoke/lost handling, and
   adversarial interleaving tests. The current one-group-per-partition
   manual assignment contract cannot be replaced by a naïve
   `subscribe(matching.commands)`: such a consumer may receive
   other partitions. Evaluate a fixed-partition-aware group assignor,
   or subscribing each per-partition group while pausing all other
   assigned partitions; the latter amplifies assignment metadata and
   cannot simply equate membership with ownership. The real broker
   test already showed a generation-2 *unassigned* member committing
   another member's partition offset. This candidate might preserve
   the external topic topology, but costs operational complexity
   and requires more testing.
2. **L2-F: trusted server-side generation-aware initialization
   control.** A broker-adjacent authorization mechanism (or separate
   trusted gateway) must prevent old Lease generations from acquiring
   a newer `InitProducerId` and from committing a stale generation.
   This is stronger than merely adding the generation to a Kafka
   header. An unmodified broker does not compare Kubernetes Lease
   resourceVersions on transaction requests. Such authorization
   requires a concrete trust, token and revocation design; it can
   impose a larger control-plane/security change than L2-G.
3. **L2-S: externally certified old-owner quiescence.** Before B
   initializes the shared ID, a trusted agent proves A's prior
   Kafka resources cannot issue delayed requests (including
   in-flight `InitProducerId`); otherwise B remains NOT_READY.
   Process deletion by itself is not proof of network drain, and
   unreachable Nodes must fail closed. This reduces changes inside
   Kafka but sacrifices automatic handover availability.

**Additional 2026-11-24 isolated falsification:** Kafka 4.3.1
confirmed that a formerly valid group member A may rejoin under
a fresh valid generation after B departs and commit a lower offset;
the broker has no knowledge that A lost Kubernetes Lease ownership.
Separately, giving A and B *different* transactional IDs to avoid
reverse PID fencing is unsafe: an A transaction that staged offsets
under a valid **former** generation can commit its outputs **after
the partition was reassigned** to B. Group-generation checks are
not a retroactive transaction-commit fence. The observed sequence
was A commits after B assignment but before B's own commit; it
does not by itself prove the post-B-commit ordering.
See the added
[P0 negative broker witnesses](../verification/archive/matching-kafka-transactions-l2-20261124.md).

Therefore neither `transactional.id = stable partition identity`
alone (reverse initialization) nor `transactional.id = owner
generation` alone (old staged commit) meets the contract. A safe
protocol needs both transaction-order fencing and externally
authorized ownership; an arbitrary client-side check cannot
turn a Kubernetes Lease resourceVersion into a Broker-enforced
initialization order. **Do not implement a superficially green
production solution while P0 remains unproven.**

**Further falsification of L2-G:** a later seven-test real broker run
demonstrated that when B **remains assigned**, an A with a *current*
group generation but **no partition assignment** can first initialize
the shared transactional ID after B, reverse-fence B and commit
next-offset 2 after B committed next-offset 4. Kafka-only membership
and assignment do not enforce a Kubernetes Lease owner. Do **not**
promote L2-G to the strict P0 implementation. Pursue broker-coordinator
generation admission (L2-F) or independently certified all-RPC
quiescence (L2-S), including actual authentication/authorization
architecture and terminal transaction marker evidence.

## Pre-implementation acceptance gates

1. **L2 protocol authority:** demonstration that a stale holder cannot
   commit a transaction or rewind the *authoritative* group offset, even
   after delayed init/JoinGroup; specify whose generation controls commit.
2. **Crash matrix:** after any abort, timeout, late ACK, lost commit response,
   B takeover and reverse-init attempt, committed Kafka output equals
   deterministic baseline; group next offset never regresses; no
   premature local coordinator/PVC advancement.
3. **Consumer configuration:** all matching.events consumers have
   `read_committed` and tested replay/Inbox behavior.
4. **Real APIs:** isolated librdkafka transaction integration tests
   reproduce Java broker findings. Do not label Java test as native proof.
5. **Clock/Lease:** separately certify C takeover margin, true apiserver
   conditional PATCH and empty-holder cases; do not assert L2 fixes them.
6. **Performance:** benchmark one-command transaction latency/p99,
   throughput, abort/recovery, broker transaction concurrency and
   read-committed LSO blocking before enabling bounded batching.

Until these gates are satisfied, fail closed on replacement and keep
current live deployments unchanged. This is the requested pre-code
design/validation phase, not production implementation approval.

## Primary API references

- Kafka Producer 4.3 API: https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html
- librdkafka C API: https://docs.confluent.io/platform/current/clients/librdkafka/html/rdkafka_8h.html
- KIP-447: https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics
