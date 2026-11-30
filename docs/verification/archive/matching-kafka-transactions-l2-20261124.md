# L2 Kafka Transactions and producer fencing: isolated broker evidence

Date: 2026-11-24, source baseline `master`
`0693ba515ce286754338b5df7beb58f4bdeb5021` plus existing unrelated
uncommitted work. Status: **focused real-broker findings reproduced, L2
strict handover NOT CERTIFIED; no production transactions introduced**.
Subsequent source-only migration to `rdkafkacpp.h` preserved existing
nontransactional semantics; its independent native Broker evidence is
at [`matching-kafka-cpp-api-migration-20261124.md`](matching-kafka-cpp-api-migration-20261124.md).

## Isolation, toolchain and limits

- Native Docker context `default`; **separate disposable**
  `simplematch-l2-fencing-lab-20261124`; never canonical
  `simplematch-live-*` or `simplematch-local-registry`.
- `apache/kafka:4.3.1`,
  `sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837`.
  One KRaft broker, single-partition RF1 topics, internal offsets and
  transactions topic RF1 / min ISR1, bound to `127.0.0.1:9092`;
  disposable container memory limit 2 GiB / 2 CPU.
- Cached Kafka Java client **4.2.1** with JDK **25.0.5** and
  `-Xmx192m`. No production binary modified. The Java client's
  `ConsumerGroupMetadata(String)` emitted a deprecation warning,
  which is important: this deliberately tests the *weaker* ID-only
  metadata path. This is a **real Kafka broker test**, not a mock,
  but it is not native librdkafka, real Lease, network proxy or full
  service integration.
- Source-aligned Native vcpkg headers contain
  `RD_KAFKA_VERSION=0x020c00ff`, corresponding to **librdkafka
  2.12.0**, with installed manifest
  `librdkafka_2.12.0_x64-linux.list`. Its C header declares
  `rd_kafka_init_transactions`, `rd_kafka_begin_transaction`,
  `rd_kafka_send_offsets_to_transaction`, `rd_kafka_commit_transaction`,
  `rd_kafka_abort_transaction` and consumer-group metadata interfaces.
  This establishes API availability, not successful native integration
  or binary behavior parity.
- Experiment sources during verification were disposable, under
  `out/verification/lease-l2-lab-20261124`; following repository rules
  the temporary Java sources/classes were removed after the run.
  Preserve the original test logs below as initial witness evidence.
  A **permanent source-owned regression** is now implemented in
  `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/KafkaTransactionalFencingL2Test.java`.
  Its isolated Testcontainers execution is registered in
  `tools/dependency-tests/build.gradle.kts` as `txFenceTest`, while
  the existing default test filters and verification tasks are preserved.
  The new test is an explicit focused integration task, not an
  automatic change to the full production-scale certification graph.

## Test A: producer epoch, transactional offset, abort and visible order

Executable Java witness: two `matching.commands`-equivalent and
`matching.events`-equivalent topics (one partition each). The test
seeded ten command records; all transactional offset commits refer to
the **commands** partition, not the produced events partition. Use
identical `transactional.id` for A/B and an intentionally *constructed
before B but first-initialized after B* stale producer. All produced
records were awaited for broker send acknowledgment. The **successful
final run** exited 0; raw log:
`out/verification/lease-l2-lab-20261124/transactional-fence-witness.log`.

```text
TX_A_COMMIT event_offset=0 group_next=2
FENCING_EXCEPTION InvalidProducerEpochException
TX_B_COMMIT event_offset=2 group_next=4
FENCING_EXCEPTION InvalidProducerEpochException
REVERSE_INIT_FENCE event_offset=4 B_fenced=true group_next=2
FENCING_EXCEPTION InvalidProducerEpochException
ABORTED_OLD_TRANSACTION old_offset=6 new_offset=8
ZERO_OUTPUT_TRANSACTION group_next=6
MULTI_OUTPUT_ABORT offsets=10,11 group_next=6
MULTI_OUTPUT_COMMIT offsets=13,14 group_next=8
READ_COMMITTED [0:A-first, 2:B-next, 4:A-stale-after-B, 8:B-after-abort, 13:committed-output-1, 14:committed-output-2]
READ_UNCOMMITTED [0:A-first, 2:B-next, 4:A-stale-after-B, 6:A-uncommitted, 8:B-after-abort, 10:aborted-output-1, 11:aborted-output-2, 13:committed-output-1, 14:committed-output-2]
ALL_WITNESS_ASSERTIONS_PASS
```

**Confirmed:**

1. B initializing the **same transaction ID** fences A's prior
   producer epoch. An old transaction cannot continue to publish
   successfully using that old epoch.
2. When A's **first** `initTransactions()` occurs *after* B has
   initialized and committed, Kafka gives A a later producer epoch.
   A then fences B, commits an old event, and with ID-only group
   metadata transactionally regresses group next-offset from 4 to 2.
   This is the decisive counterexample to “stable transactional.id
   alone proves Lease-based owner order.”
3. When B initializes while A has an uncommitted transaction,
   A's uncommitted event remains in the physical log but is invisible
   to `read_committed`; B's subsequent committed record is visible.
4. An offset-only transaction advances the group next-offset from
   2 to 6 without producing a business event.
5. An aborted transaction containing two outputs exposes neither
   output to `read_committed`, and the previously committed group
   offset stays 6. A later committed two-output transaction makes
   both outputs visible and atomically advances the group offset to 8.

Note that data offsets in the event log are **not necessarily
consecutive**: control batches occupy offsets. A verifier must
compare logical records and their order, not assume offsets 0,1,2,...
for `read_committed`.

The reverse-init scenario intentionally delays a Java method call,
not a Kafka wire-level request; the retained result proves the broker
permits this ordering, but **does not** establish a real paused network
packet or native Pod fault injection.

## Test B: real consumer group generation vs ID-only metadata

Use two consumers subscribed to one topic in the SAME group. A joins
generation 1 and retains that metadata. B joins, causing generation
2; the test polls both consumers, confirming actual assignments and
memberships. Two separate transactional producers each send a record
and an input offset. B sends group next=4 using **current** generation-2
metadata; A then attempts group next=2 using **stale** generation-1
metadata. The successful witness exited 0; raw log:
`out/verification/lease-l2-lab-20261124/group-generation-witness.log`.

```text
GROUP_FIRST generation=1 ... assignA=[sm-l2-gen-20261124-a-0]
GROUP_NEW generation=2 ... assignB=[] assignA=[sm-l2-gen-20261124-a-0]
STALE_GROUP_REJECTED CommitFailedException
GROUP_COMMIT_FINAL persisted_offset=4 old_rejected=true
GROUP_GENERATION_ASSERTIONS_PASS
```

**Confirmed:** a real stale group generation was rejected; the group
checkpoint remained 4. Crucially, the newer group member B had **no
partition assignment** in this one-partition test but still succeeded
in transactionally sending an offset for it. Thus a current membership
generation **alone does not prove fixed-partition assignment**.
The application must validate assignment and hold an independent,
sound per-partition ownership protocol. The prior Test A used
ID-only group metadata, not a joined generation; those two modes
must not be conflated.

## Reproduction contract

Run only on a newly created, explicitly disposable broker; confirm
Docker context `default`, unused port `127.0.0.1:9092`, pinned image,
and that no canonical containers will be touched. With the cached
Kafka client 4.2.1 and SLF4J API JARs, create a standalone Java
fixture or permanent narrow JUnit/Testcontainers regression:

1. Create new unique test topics/consumer groups/transaction IDs;
   set 1 partition RF1, `transaction.state.log.replication.factor=1`,
   `transaction.state.log.min.isr=1` and
   `offsets.topic.replication.factor=1`. Never apply these RF1
   settings to production Kafka.
2. For Test A, seed input commands, use `enable.idempotence=true`,
   `acks=all`, shared `transactional.id`; invoke A init+commit,
   B init+commit, **A delayed first init+commit**. Assert fencing
   error, committed offsets, and both isolation-level event views.
   Then test old-open-txn abort, zero output offset-only, two-output
   abort, and two-output commit.
3. For Test B, subscribe actual A and B consumers to same topic,
   poll to complete rebalance, snapshot generation and member ID;
   commit B offset with current `consumer.groupMetadata()` and
   attempt stale A metadata. Assert `CommitFailedException`,
   final offset 4 and the recorded assignment state. Never replace
   the stale metadata with ID-only metadata for this assertion.
4. Report separate Java client, real broker, native librdkafka,
   isolated Lease API and downstream integration levels. A failure
   or timeout to establish the required generation is **FAIL or
   INCONCLUSIVE**, not a claimed PASS.

The recorded broker's single-node internal transaction-topic config
was inspected and found RF1 and minISR1. It used approximately
333 MiB while running. No multi-broker failover, network request
delay proxy, actual two-Pod Lease race, real librdkafka transaction
adapter, complete FIX trade or PostgreSQL output was exercised.

## Permanent regression and verified execution

After the original disposable manual witness, the real-broker scenarios
were reimplemented at the **public Apache Kafka Client boundary** as
three self-contained JUnit tests in the repository. The fixture creates
its own `apache/kafka:4.3.1` Testcontainers broker with RF1 transaction
and offsets internal topics; generated topic/group/transaction identities
are unique per test, and Testcontainers owns broker cleanup. In the
ID-only/Manual Assignment negative test, `KafkaConsumer.assign()`
and `consumer.groupMetadata()` are now used directly to obtain
unknown generation -1, **without constructing deprecated metadata**.
The full-group test uses genuine `subscribe()` and actual changing
group metadata. There is no production Matching code modification.

```text
./gradlew :tools:dependency-tests:txFenceTest --offline --no-daemon --console=plain
BUILD SUCCESSFUL in 34s
KafkaTransactionalFencingL2Test: tests=3, failures=0, errors=0, skipped=0
```

The source-aligned XML evidence is at
`tools/dependency-tests/build/test-results/txFenceTest/TEST-com.simplematch.tools.dependencies.KafkaTransactionalFencingL2Test.xml`.
All three tests passed: reverse initialization/offset regression, abort
plus zero/multiple output atomicity, and actual generation rejection
despite unassigned-member acceptance. This means **the assertions
successfully detect the unsafe behavior**, not that the L2 ownership
protocol passed its safety requirement. No native transactional
implementation, inter-Pod Lease takeover or downstream integration was
exercised by this JUnit fixture.

Evidence integrity (SHA-256 of final successful logs):

```text
transactional-fence-witness.log  da866e9111a41dec6c87ec69c1851ac25155ca9dcb44bc6ab1952ecfa00493f1
group-generation-witness.log    549f0923221eeb6c2af77a6ebeeb95b203b6ddc77108683e40ea4e1c205dc88b
```

The run-owned container's `simplematch.io/lifecycle=disposable`
and `simplematch.io/managed-by=l2-transaction-design` labels and image
digest were inspected before stopping it. `docker inspect` subsequently
returned `no such object` after `--rm` cleanup; temporary Java
sources/classes were removed. No canonical kind, registry, secrets, or
existing A-E executable WIP were changed by the L2 experiment.

## Compatibility / acceptance summary

### Additional P0 falsification tests (2026-11-24)

The current Testcontainers fixture now has **six real-broker tests**:
three original cases, two further negative safety witnesses, and one
positive control that shows the narrower conditions where stale
generation metadata is rejected. All run against isolated Kafka 4.3.1
with real assignment/transactions, not mock callbacks.

**Old owner rejoins a fresh group generation.** A joins the
commands group and then leaves. B takes the assigned partition and
commits input next-offset 4 with a stable shared `transactional.id`.
B subsequently leaves the group (modeling loss of Kafka membership).
The former A rejoins, receives a **newer valid group generation**,
then performs its delayed first producer initialization. Broker
fencing reverses onto B, and A's old command is successfully
committed with the fresh group metadata, taking the group next-offset
**4 → 2**. Both B and A events are visible under `read_committed`.
This does **not** exercise Kubernetes Lease enforcement: it proves
Kafka group eligibility alone does not encode that Lease.

**Different `transactional.id` values cannot fix the gap.** A joins
generation G and in one transaction stages a business event and
input next-offset 2 using **valid G metadata**. A then leaves the
group while its transaction stays open. B joins a newer generation
and acquires the partition, using a different producer transaction
identity (as would result from suffixing the ID with a Lease
generation). After B's assignment, A's **already-staged**
transaction can still commit: its event becomes visible to
`read_committed`. B then commits the new event and next-offset 4.
The broker output contains both
`A-staged-before-rebalance` and `B-new-generation`, despite A
having lost its group assignment before its transaction committed.

The second test was first authored as the **desired safety
assertion**: only B's output should be visible. It went RED with
`expected: [B-new-generation]` versus
`actual: [A-staged-before-rebalance, B-new-generation]`.
The retained permanent test asserts this demonstrated *unsafe*
behavior as a negative design witness; its later PASS is not a
safety acceptance. The result directly shows that validating
membership at `sendOffsetsToTransaction` is **not** retroactive
Revocation fencing of a transaction that was staged earlier.
It establishes stale output visibility after B's assignment;
it does **not** establish that A can commit after B has already
committed, since in the observed ordering A committed before B.

**Positive control: shared ID, old generation, delayed init.** B
joins a newer group generation, commits next-offset 4, and remains
assigned to the command partition. A uses its **delayed first
transactional initialization** with the *same* transactional ID,
which does fence B's Producer epoch. A can append a tentative event,
but staging input next-offset 2 using A's saved **old group
generation** returns `CommitFailedException`; the client aborts.
Kafka committed-next stays 4, and `read_committed` exposes only B.
This demonstrates **conditional stale-generation protection**,
not a globally safe handover: A can still rejoin as a current
member, and B remains subject to reverse producer fencing.

Execution after these additions:

```text
./gradlew :tools:dependency-tests:txFenceTest --offline --no-daemon --console=plain
BUILD SUCCESSFUL in 23s
KafkaTransactionalFencingL2Test: tests=6, failures=0, errors=0, skipped=0
```

The pre-addition 3/3 test evidence earlier in this file remains
historical baseline only. All three *new* tests are either negative
counterexamples or a narrowly scoped positive control and **do not
certify L2 owner safety**.

**Later source-aligned seven-test execution:** An additional negative
test `unassignedCurrentGroupMemberCanReverseFenceAssignedOwnerAndRegressOffset`
maintains two joined members with exactly one assigned command
partition. B is the assigned member and first initializes the stable
transaction ID, commits `B-assigned-owner` and group next-offset 4.
The other member A has **no partition assignment**, but holds a
**current, equal Kafka group generation**. A then first initializes
the same transactional ID, fences B, and transactionally commits
`A-current-unassigned` with group next-offset 2. B's assignment
remains unchanged throughout. Under `read_committed`, both events
are visible. The desired safety assertion `expected: 4` went RED
with `actual: 2`; the permanent test asserts this unsafe behavior
explicitly, not P0 acceptance. This test does **not** include a
real Kubernetes Lease client or a wire-level delayed packet.

Here, `4 -> 2` is the **consumer group's committed-next input offset**
for the `matching.commands`-equivalent partition. It does **not**
truncate, rewrite, or rewind the physical Kafka topic log. A producer
transaction simultaneously appends A's business record to the
`matching.events`-equivalent output topic and updates Kafka's
consumer-group offset metadata. The broker's group-generation check
authenticates A's current group membership, **not** the application's
partition assignment and **not** the Kubernetes Lease holder.
The test deliberately does not invoke the production Lease permit
admission path: it falsifies Kafka-only authority, not a claim that
SimpleMatch production Lease enforcement has already been bypassed.

```text
./gradlew :tools:dependency-tests:txFenceTest --offline --no-daemon --console=plain
BUILD SUCCESSFUL in 25s
KafkaTransactionalFencingL2Test: tests=7, failures=0, errors=0, skipped=0
```

Latest evidence:
`out/verification/lease-l2-lab-20261124/l2-unassigned-current-member-red-20261124.log`
and `l2-seven-test-broker-witness-20261124.log`. The preceding
six-test run remains historical. The Java broker test passing **does
not** satisfy the cross-system P0 safety requirement.

Evidence: `out/verification/lease-l2-lab-20261124/`
`l2-rejoin-proof-20261124.log`,
`l2-old-staged-order-b-20261124.log`, and
`l2-six-test-broker-witness-20261124.log`. The Java source is
`tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/KafkaTransactionalFencingL2Test.java`.

| Requirement | Evidence | Verdict |
| --- | --- | --- |
| B init fences earlier A epoch | Java + Kafka 4.3.1 | PASS (isolated) |
| Stale A late init cannot fence B | Reverse init succeeded and fenced B | **FAIL** |
| ID-only transactional offsets are monotonic | Committed 4 then 2 | **FAIL** |
| Actual stale group generation rejected | Rejected `CommitFailedException` | PASS (isolated) |
| Group membership implies partition assignment | Nonassigned group member committed offset | **FAIL as a claim** |
| B holding assignment prevents A from reverse-fencing and regressing offset | Current unassigned A fenced B and committed group next 4→2 | **FAIL** |
| Old A rejoining a fresh group generation still lacks Lease | Successful rejoin and 4 → 2 | **FAIL for group-only authority** |
| Unique transaction ID per owner blocks old staged output | Old event committed after group assignment moved | **FAIL** |
| Aborted outputs hidden to read_committed | Old / two-event abort tests | PASS (isolated) |
| Zero-output and multi-output atomic offset | Actual committed offsets 6 / 8 | PASS (isolated) |
| Native librdkafka and driver parity | No native transactional implementation | NOT TESTED |
| Kafka commit ACK loss / in-flight wire pause | No proxy / injector | NOT TESTED |
| PVC lag behind committed Kafka checkpoint | Source-level replay gap identified | NOT TESTED |
| Real apiserver/Lease/PATCH margin | Separate C validation | NOT TESTED |
| All downstream critical consumers read_committed | All five configured; four new effective factory tests PASS | **PARTIAL: runtime broker E2E pending** |
| QuickFIX and Persistence DB progress on duplicate replay | Two real PostgreSQL RED→GREEN tests; monotone upsert | PASS (focused), broader checkpoint recovery pending |
| Complete business/FIX exactly-once | No integration test | NOT TESTED |

This is deliberately a **negative architecture validation**:
selection of L2 remains the chosen direction, but the current plan
has an empirically demonstrated safety hole. See
[`matching-kafka-transactions-l2-20261124.md`](../../plans/matching-kafka-transactions-l2-20261124.md)
for required additional cross-system admission, group assignment and
recovery design. Do not implement or deploy L2 by adding only stable
`transactional.id` and `send_offsets_to_transaction`.
