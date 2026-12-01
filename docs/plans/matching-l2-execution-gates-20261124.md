# L2 Kafka Transactions + Broker Fencing: ordered implementation gates

Status: **P0 BLOCKED / no production Kafka transaction integration**.
Local-only interpretation (2026-12-01): *production integration* in this dated
plan means enabling Kafka transactions in the authoritative Matching path, not
running a Staging/Production deployment. Strict P0, atomic Matching publication
and replay/convergence invariants remain relevant to Local, while the L2-S/L2-F
candidate sequence is not automatically a required Local execution scenario.
The original Broker experiments and their Kafka versions are dated evidence,
not a new current-source acceptance result.
Date: 2026-11-24. Source base `master` `0693ba51` and pre-existing
uncommitted Lease / Market Data / C++ Kafka API migration work.

**Owner architecture interview update, 2026-11-25:**
See [P0 practical-risk decision tree](matching-p0-practical-risk-decision-tree-20261125.md)
and [ADR 0012](../adr/0012-atomic-kafka-publication-with-downstream-convergence.md).
The selected direction is to assess L2-S and realistic failure reachability
**without modifying Apache Kafka source code**, then assess alternative
project architectures and engineering references if L2-S is insufficient.
Within-Kafka command publication must be atomic, while independent
downstreams must eventually converge rather than appear atomically together.
P4 Consumer Compatibility is distinct from the conditional application-level
Command Completion Protocol. These are **design decisions**, not evidence
that P0 is satisfied or P4/transactions are activated.

The owner explicitly authorized completing L2 end-to-end in priority
order, with AGENTS.md, development-workflow, skill routing, test-first
implementation, and Jason Turner / Google C++20 review **before every
C++ change**. This authorization does **not** permit silently weakening
the strict ownership and replay contract, touching the canonical
kind/registry or broad cleanup, or claiming a negative witness is an
accepted production implementation. Work proceeds only through
passed safety gates.

## Global invariants

- Single effective owner per Matching input partition; a superseded
  Lease holder cannot commit new visible output or lower the
  authoritative group next-offset.
- A later authorized holder cannot have its initialized
  transactional producer reversed/fenced by a late stale holder.
  **This strict availability/fencing goal is not currently met**.
- For input offset O, the *entire* 0..N deterministic Matching output
  record set and source next-offset O+1 commit atomically. No partial
  visible event set, premature Coordinator commit or PVC checkpoint.
- `read_committed` projections, Inbox, PostgreSQL and FIX replay
  converge with deterministic baseline under crash, restarts,
  failover and duplicate delivery. Preserve Event ID, Trade ID,
  original key, bytes and output ordering.
- Keep existing **two SPSC Matching rings**, single matching writer,
  Lease fail-closed, Kafka ACK-before-commit semantics until the
  atomic transaction replaces that pair, and all existing CI.
  No transactions are silently enabled in production.

## Dependency-ordered gates

| Order | Owner / smallest seam | Required proof | Status |
| --- | --- | --- | --- |
| P0 | Lease/Broker transaction authority | Arbitrary old `initTransactions`, group rejoin, revocation, old staged offsets, B takeover: no late A commit, no offset regression **and no reverse-fence of B** | **BLOCKED: counterexamples** |
| P1 | C++ `RdKafka::KafkaConsumer` group assignment | Real joined generation, exact one-partition assignment, revoke/loss, correct per-partition group migration and offset authority | NOT IMPLEMENTED |
| P2 | C++20 `RdKafka::Producer` transactional session | RED->GREEN, RAII move-only API, 0..N outputs + `send_offsets_to_transaction(O+1)` + commit, no independent commit | NOT IMPLEMENTED |
| P3 | Coordinator, Matching Core, local PVC and Lease | Abort/unknown commit/ACK/recovery replay, Kafka committed-next K ahead of PVC P, deterministic repair without republishing or premature state advance | NOT IMPLEMENTED |
| P4 | Five `matching.events` consumers and external sinks | `read_committed`, transactional control-offset gaps, monotone checkpoint, durable retry/Inbox/FIX/PG consistency | PARTIAL: four consumer factories and two SQL checkpoints fixed; gap/retry/broker E2E pending |
| P5 | Real fault matrix, performance and certification | Native+Kafka, one-node/two holders, Lease API, low-latency/throughput/p99, RED->GREEN, full source-aligned `verifyAll` with independent Standards/Spec reviews | NOT RUN |

### P0. Why current proof forbids production implementation

All results are from a real disposable Kafka 4.3.1 single-broker
Testcontainers fixture, Java Kafka Client 4.2.1; the seven-test
`txFenceTest` verifies what the Broker actually permits:

1. **Stable ID / old A delayed first Init:** B initialized and committed
   first; A later initialized *the same* `transactional.id`,
   fenced B, and with ID-only group metadata reverted next-offset
   **4 to 2**. Actual saved group generation prevents this narrower
   stale-metadata commit, but not rejoin.
2. **Old A Group rejoin:** after B left the group, A got a fresh
   generation and assigned partition, then committed an old event
   and 4→2 using the shared ID. Kafka Group Coordinator cannot
   distinguish the old Kubernetes Lease holder.
3. **Different transactional IDs:** A staged event+input offset under
   its previously valid generation; B later gained the assignment.
   A's already-staged transaction **still committed after B became
   assigned**, leaving stale A output `read_committed` visible
   alongside B. This disproves changing the ID per owner/generation
   as a complete substitute for broker fencing.
4. **Narrow positive control:** with the stable ID and **old** group
   generation, delayed A initialization fences B but A's stale
   `sendOffsetsToTransaction` is rejected, and its abort keeps
   only B visible. This is **conditional**, not proof of safe
   autonomous replacement.
5. **Current but UNASSIGNED group member:** B retained the only
   command-partition assignment; another current member A had no
   assignment. A's later first `initTransactions()` reversed B's
   producer fencing, then successfully committed output and regressed
   the source group next-offset **4 to 2** using its *fresh* group
   metadata. This is a broker/group-only negative witness, without
   a Kubernetes Lease client. Keeping B assigned is insufficient.

The old-staged test first used a desired invariant (only B visible)
and failed RED on the actual Broker. The permanent test then
records the observed counterexample, not a falsely passing safety
contract. Source and logs:
`tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/KafkaTransactionalFencingL2Test.java`,
`out/verification/lease-l2-lab-20261124/`,
[`L2 broker evidence`](../verification/archive/matching-kafka-transactions-l2-20261124.md).
The seven-test source-aligned run is retained as
`out/verification/lease-l2-lab-20261124/l2-seven-test-broker-witness-20261124.log`
(JUnit **7/7**, zero failures, zero warning/error lines). The earlier
six-test run remains historical evidence, not the current result.

**Strict P0 cannot be closed** by client-side Lease checks,
Group Generation, a common transactional ID, or an ID with the
Lease generation **alone**. Under arbitrary process/network pauses,
an old `InitProducerId` request might reach the Broker *after*
B's, because the Broker does not compare the Kubernetes Lease
generation. Likewise a Group Generation that was valid during
offset staging does not retrospectively revoke that already staged
transaction on every order of operations.

### P0 architecture decision required before P1–P2

Do not downgrade the safety requirement to “B may fail closed after
old A reverses its epoch” without an explicit reviewed change in
acceptance. The currently safest implementation path is **L2-F:
trusted monotone generation admission enforced at the Broker
operation boundary**, with the following design obligations:

- A durable monotone partition ownership generation is bound to
  an authenticated producer identity; the check must be enforced
  for initialization and every state-changing transaction operation,
  not merely a client-supplied Event header or best-effort local
  before/after check.
- The **generation advance** must be linearizable with any in-flight
  old `InitProducerId`, offset-stage and EndTxn operation. A
  Kubernetes Lease `resourceVersion` is not natively enforced
  by Kafka; a broker ACL update with no global request-order
  barrier is also insufficient evidence.
- A B handover may start only after the trusted authority has
  installed B's generation and proven older requests can neither
  initialize a higher producer epoch nor commit a visible output;
  reject/wait fail closed when that cannot be established.
- Prove how this authority integrates Kafka broker restarts,
  multiple coordinators, authorization, group state migration,
  recoverability, and security. A custom Kafka authorizer or
  gateway is only a **hypothesis**, not a certified solution.

Kafka 4.3.1 primary-source limits (not positive P0 proof):

- [`Admin.fenceProducers`](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/153816406/KIP-618+Exactly-Once+Support+for+Source+Connectors)
  issues an ordinary `InitProducerId` with unspecified PID and epoch;
  a later old-owner `InitProducerId` may reverse the fencing.
- The [broker `Authorizer` interface](https://kafka.apache.org/43/javadoc/org/apache/kafka/server/authorizer/Authorizer.html)
  authorizes requests before coordinator execution. ACL updates are
  asynchronous and not an atomic compare-and-swap against transaction
  coordinator state; `Admin.createAcls/deleteAcls` are not a durable
  generation/EndTxn linearization primitive.
- With [KIP-890 / transaction.version=2](https://kafka.apache.org/43/operations/transaction-protocol/),
  the producer epoch may advance *per transaction*; this strengthens
  Kafka's own transaction protocol, not Kubernetes Lease authority.
  Kafka 4.3.1 `TransactionCoordinator.scala` may acknowledge `EndTxn`
  before all commit/abort markers reach partition leaders. Trusted
  handover must account for terminal markers and the `read_committed`
  last stable offset, not just a successful EndTxn RPC.
- Current canonical Kafka uses PLAINTEXT rather than authenticated
  per-owner principals. Any proposed principal-based Broker admission
  requires a separately reviewed authentication, authorization,
  rollout, failover and rollback architecture before a positive PoC.

Alternative L2-S (trusted hard quiescence and drain of all old
Kafka RPCs before B starts) remains a candidate; Kubernetes Pod
deletion alone is **not** proof of complete Broker-side request
quiescence. L2-G with a stable ID may be a valid *weaker*
fail-closed correctness protocol, but it can reverse-fence B,
and therefore is not the strict P0 chosen here.

### Proposed P0 authority state machine (DESIGN ONLY)

The smallest credible authority seam must govern one immutable tuple
`(cluster, matching input partition, stable transactional.id)` and
persist a monotonically increasing `ownership_generation`, the
authenticated holder identity, and an admission state. The current
Kafka deployment has no such trusted authority. A client-supplied
generation or Kubernetes `resourceVersion` cannot substitute for it.

1. **ACTIVE(g,A):** only authenticated A/g may initialize or mutate the
   matching transaction. The server must check authorization inside
   the transaction-state mutation's serialization point, not only
   before dispatching it. All output and next-offset changes must be
   attributable to this one authority. New authority cannot be granted
   merely because a consumer successfully rejoins a Kafka group.
2. **CLOSING(g):** stop admission of A's *new and delayed* producer
   initialization, transaction staging and EndTxn before changing the
   Kubernetes Lease holder. Serialize this closing transition with
   already-authorized `InitProducerId` and `EndTxn` at the authoritative
   coordinator. A request that passed an earlier ACL check but has
   not mutated coordinator state must still be rejected after closing.
3. **DRAINING(g):** reconcile every already-accepted old transaction.
   An earlier PREPARE_COMMIT decision cannot simply be undone: wait
   for terminal commit/abort markers and authoritative consumer-group
   offset materialization, or remain fail-closed. EndTxn ACK alone is
   insufficient evidence because partition marker publication can
   follow it. The protocol must also distinguish Kafka physical LEO,
   last stable offset, and the source group's committed-next offset.
4. **DRAINED(g):** record the certified source committed-next K and
   prove A can no longer alter that watermark or reverse-fence any
   later producer. Conditional Lease takeover from A to B may now be
   attempted. If the Kubernetes CAS fails, do **not** open an older
   generation speculatively; reconcile the holder and restart safely.
5. **ACTIVE(g+1,B):** only after both Lease CAS and trusted broker
   admission advance succeed may B initialize. B reconstructs the
   Matching Core to authoritative K before publishing new outputs.
   B starts NOT_READY if the control-plane or Broker confirmation is
   missing or ambiguous. Every later source offset commit must be
   monotonic; ordinary Kafka Group Offset commits alone do not enforce
   the application's per-owner watermark order.

This is a **specification**, not a working Kafka 4.3.1 implementation.
Kafka currently exposes no public atomic `TransitionOwner` API that
binds K8s Lease generation, `InitProducerId`, in-flight EndTxn,
transaction markers and committed group offsets. A Kafka coordinator
fork/patch would require integration with its durable state, group
coordinator and partition leaders. A trusted RPC gateway is another
possible implementation **only** if owners cannot bypass it, it owns
the privileged Kafka credentials, serializes all transaction effects,
and blocks takeover indefinitely for an unresolved forwarded request.
The current unauthenticated PLAINTEXT Kafka deployment satisfies
neither implementation's prerequisites. No production topology or
security configuration should be changed merely to make a toy PoC
appear green.

Until P0 is resolved, **production Matching code must stay
nontransactional**. P1–P5 contain real work, but source edits that
assume the rejected security model cannot establish L2 acceptance.

### P0 alternative: Kafka-native stable-offset handover (conditional)

**Positive Kafka-only witness; not strict Lease P0.** The earlier
distinct-ID counterexample proves that assignment is not a commit barrier.
It does not disprove Kafka EOS with the complete
[KIP-447](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103093950/KIP-447%2BProducer%2Bscalability%2Bfor%2Bexactly%2Bonce%2Bsemantics)
stable-offset recovery sequence. Distinguish a candidate from an
activated publisher. Reuse the current per-partition group naming
(`matching_main.cpp:469`), but replace manual assignment with a real
joined session. Use a unique transactional ID per acquisition so delayed
initialization of A's own ID cannot reverse-fence B.

1. Join and verify the actual assigned partition. Freeze the complete
   group membership metadata for that acquisition; never refresh it
   automatically to authorize stale work. A revoke, loss, generation change,
   uncertain assignment or Lease expiry terminates the acquisition.
2. While NOT_READY, obtain a stable, explicitly present source offset K
   using read_committed OffsetFetch. If pending old offset commits exist,
   wait for their terminal outcome or fail closed. Do not interpret missing
   Admin results or a timeout as offset zero, and do not treat EndTxn ACK
   as the barrier. Bootstrap is a separate certified empty-history case.
3. Recover core/PVC state to K without republication. Recheck the exact
   acquisition/assignment/Lease and initialize the uniquely scoped producer.
   Never use another acquisition's transactional ID. Process only the
   contiguous assigned input prefix. Every transaction, including zero
   output, must stage its exact next source offset with frozen full group
   metadata before EndTxn(commit); failed or uncertain stage is never
   converted into an output-only commit. No independent group commit.
4. Keep the existing two SPSC rings, EOI, ACK accounting, and per-event
   downstream Inbox contract. If authoritative atomic Kafka output/offset
   is proven, do not add application completion headers, synthetic zero
   output records or two-pass payload reads merely to duplicate that
   responsibility. P4 still needs trusted sequential visible delivery,
   durable retry/seek and checkpoint correctness; external FIX is separate.

The Native adapter still uses direct assign
(`rdkafka_runtime_adapter.cpp:183-197`), not this group protocol.
The pinned librdkafka 2.12 API documents stable offsets for
read_committed (`rdkafka.h:4518`). The existing startup offset-query seam
now explicitly pins `isolation.level=read_committed` and retries
`ERR_UNSTABLE_OFFSET_COMMIT` within the **existing five-attempt budget**;
timeout and exhaustion continue to fail closed. This is bounded liveness
hardening, NOT transactional admission or a change to Kafka group
authority. Missing committed offsets remain `nullopt` in `offsets()`;
the existing Driver treats absent and K=0 alike
(`matching_partition_runtime_driver.cpp:209-213`). A future joined
acquisition MUST require an explicitly present stable K or independently
certify first-time bootstrap; it must not inherit that conflation.

**Real broker evidence (2026-11-24):** offline cached Kafka 4.2.1,
private single-node Embedded KRaft Broker, Java client 4.2.1.
With distinct IDs, an old transaction staged K=2 over prior K=0,
then B received a new generation. Unstable Admin fetch returned K=0;
stable Admin fetch omitted the pending partition, and consumer
`committed()` timed out while A was unresolved. An immediate stable
Admin fetch after EndTxn also omitted the partition in a diagnostic
run. After the consumer stable barrier, old commit recovered K=2 and
old abort K=0; actual seek returned that first input offset. A later
stage using frozen old metadata failed with CommitFailedException.
A delayed init of A's own distinct transactional ID did not fence B;
B committed K+1 and the expected read_committed output. Both commit
and abort scenarios PASS. Retained broker log:
`out/verification/lease-l2-lab-20261124/stable-offset-embedded-20261124.log`.
An initial harness error (eager construction of negative
OffsetAndMetadata) was corrected, and the missing-entry/marker-race
diagnostics are retained separately. The positive regression was added
to the existing `KafkaTransactionalFencingL2Test` as two parameterized
cases, compiled with the normal offline Gradle target; its then-current
test body executed 2/2 against the private embedded broker with only the
fixture substituted. The **source-aligned regression log** is
`out/verification/lease-l2-lab-20261124/stable-offset-regression-embedded-20261124.log`;
the earlier `stable-offset-embedded-20261124.log` is a separate
exploratory harness. The normal Docker 4.3.1 txFenceTest was NOT rerun;
the prior seven-test 4.3.1 evidence remains historical and is not a
9/9 claim. The isolated broker was destroyed. No production cluster
or CI changes.

**Permanent broker-negative regression:** A leaves the commands group;
B acquires the command partition, verifies stable K=0, then commits an
output and next K=4 using its own transactional ID. A subsequently
rejoins the same group **only for an unrelated topic**; B retains the
command partition, but A receives a fresh valid group generation.
With a different transactional ID, A successfully commits a new output
and `matching.commands` next-offset **4 → 2**. This was observed against
isolated Embedded Kafka **4.2.1**: the desired non-revivable invariant
failed RED (expected 4, actual 2), then the permanent negative-control
assertions passed GREEN with visible records `[B-stable, A-revived]`.
The fixture does NOT run a Kubernetes Lease; former-holder status is
simulated. Logs: `acquisition-revival-{red,green}-20261124.log` in the
same lab directory. This closes the previously untested combined
counterexample for 4.2.1, not for 4.3.1 or deployed Lease.
Joining A also advances B's group generation, so a compliant B must
fail closed rather than keep publishing under its frozen generation.
The witness isolates missing **broker-enforced non-revival**: A deliberately
starts a new Kafka acquisition without a new Lease, violating the
proposed cooperative client rule. It does not assert that a compliant
old A can bypass its own explicit Lease check.

**Native C++ probe:** `RdkafkaRuntimeAdapterTest` gained RED→GREEN for
a first `ERR_UNSTABLE_OFFSET_COMMIT` followed by stable K=2, plus
exhaustion staying fail-closed. The optional existing
`RdkafkaCppApiBrokerTest` seam has one isolated stable-offset case.
Against private Embedded Kafka 4.2.1, a Java producer staged group
next K=2 in an unresolved transaction; actual C++
`RdkafkaDirectPartitionKafkaConsumer::offsets()` returned K=2 only
after commit. A shorter one-second query timed out safely when the
transaction remained pending; the opt-in probe used a five-second
query deadline and passed 1/1, with the old transaction committing
during the request. Neither test changes the production poll timeout.
Logs: `native-stable-offset-{red-test,green-test,real-broker}-20261124.log`
and `native-stable-offset-cpp-smoke-20261124.log` in the same lab.
The probe uses the existing **manual assignment** consumer, not the
hypothetical joined generation-aware C++ transaction interface.
Focused offline full-native-dev CTest: 181 registered, 0 failures, two
Broker opt-in tests skipped in the ordinary suite; the new opt-in C++
Kafka Broker case was run separately (1/1 PASS). Java
`compileTestJava` succeeded; CheckstyleTest and PMDTest tasks were
skipped by the build configuration, not counted as a quality PASS.

**Remaining contract gap:** old A may commit an already-staged transaction
after B's Kubernetes Lease acquisition/assignment but before the stable
barrier. A rejoining with fresh group metadata is not fenced by the
old-generation check; a group member need not have partition assignment
to stage an offset under the existing broker witness. Unique IDs also
do not fence an output-only transaction. Thus the cooperative
Kafka-native design requires an independently enforced, non-revivable
acquisition and a proof of the generation/offset barrier across broker
failover. It changes the activation boundary if Kafka Group plus
stable offset becomes authoritative instead of the Kubernetes Lease CAS.
Do not silently change the original strict no-late-write contract,
and do not assert that late old group joins cannot disrupt B. Strict
P0 remains BLOCKED. A reviewed choice of the authority/availability
contract, source-aligned Native and pinned Kafka 4.3.1 fault tests are
required before production activation. Prefer this smaller conditional
candidate over completion-protocol complexity **only if** those
obligations are satisfied; otherwise retain L2-F/L2-S as strict options.

## P4 known cross-service compatibility blockers

The following is a dated 2026-11-24 implementation and experiment inventory,
not a current Local UMD acceptance receipt. Legacy Market Data Projection
references describe the superseded consumer; the accepted Local design uses
Unified Market Data (ADR-0015/0018). The `read_committed` configurations and
the `KafkaTransactionalFencingL2Test`/`txFenceTest` fixture are present in the
current shared source, but their presence does not prove broker E2E, strict P0
or the full current Local `verifyAll`.

Independent source inspection, not yet reproduced end to end:

- Query already specifies `read_committed`; Account,
  Persistence, QuickFIX Gateway and Market Data Projection now specify
  it in their Spring Kafka consumer properties. Their respective
  Spring Boot integration tests verify the effective `ConsumerFactory`
  property, including when listeners are disabled in the test profile.
  **Further broker end-to-end visibility and deployed override checks
  remain pending.**
- Query `JdbcQueryProjectionState` and Market Data
  `MarketDataProjectionProgressStore` expect physical Kafka
  offsets to increase by exactly one. Transaction control records
  and aborted transactions make `read_committed` positions jump;
  redesign checkpoint progression without masking real loss.
- **Current Local Unified Market Data is a separate P4 blocker, not the
  legacy Projection above.** `UnifiedRawKafkaConsumers` already selects
  `read_committed`, while `JdbcUnifiedMarketDataProjectionStore` requires
  each visible `matching.events` offset to equal PostgreSQL
  `expectedNext` exactly and fingerprints the observed physical prefix.
  A future transactional Matching publisher can create aborted/control
  positions invisible to this consumer. Before enabling L2, define and
  verify a visibility-aware physical-position, retained-history and
  checkpoint/provenance contract for **Unified** that distinguishes legitimate
  Kafka transaction gaps from missing committed business records. Prove
  restart, reassignment and rebuild against actual broker commit/abort/control
  records while preserving EventID/payload checks, PostgreSQL
  commit-before-ACK and fail-closed truncated-history behavior. Do **not**
  permit arbitrary offset jumps or weaken today's strict UMD source proof
  merely to make an unproven L2 experiment pass.
- QuickFIX `FinalFixDeliveryProgressStore` and Persistence
  `MatchingConsumerProgressStore` now refuse to overwrite progress N
  with replay M<N, with independent PostgreSQL RED→GREEN regression
  tests for duplicate Inbox events. Account already uses a monotone
  maximum. Broker-level consumer commits and visibility-aware gaps
  still need end-to-end tests.
- Market Data acknowledges some records before volatile scheduled
  retries are durable, exposing crash loss and out-of-order
  progress; test restart and delayed O / O+1.
- Kafka latest-log-end vs committed progress may include
  transactional control records; adapt readiness and lag
  calculations with explicit LSO semantics.

Focused implementation evidence (2026-11-24):
`out/verification/lease-l2-lab-20261124/l2-p4-isolation-red-20261124.log`,
`l2-p4-isolation-green-20261124.log`,
`l2-p4-modules-test-20261124.log`,
`l2-p4-progress-persistence-red-20261124.log`,
`l2-p4-progress-persistence-green-20261124.log`,
`l2-p4-progress-gateway-red-20261124.log`,
`l2-p4-progress-gateway-green-20261124.log`.

### P4 candidate: complete a command without another nonzero-output record

**DESIGN ONLY / NOT SELECTED for current Local.** This candidate for canonical
logical output and its subsequent two-pass consumer variant are not requirements
to deploy an application-level completion protocol. ADR-0012 instead selects
atomic publication of Matching output plus source offsets inside Kafka, with
durable downstream convergence. Neither proposal replaces strict P0 proof.
The current InputOffsetLedger enforces consecutive `matching.commands` offsets
within a trusted topic/partition lineage and recovery baseline. Reuse
`MatchingEvent.source_input_offset`, `output_index`, and the runtime's
`RuntimeEndOfInput.output_count`; do not add a global sequence or another ring.

- Nonzero output: retain the exact existing EventID, key and raw value.
  Exactly the final event carries one versioned, 32-byte completion digest header;
  malformed or repeated completion headers fail closed.
  its existing output index plus one is the count. With fixed-size per-event
  hashes h[i] = SHA256(raw value[i]), define D = SHA256(ASCII
  "simplematch.command-completion.v1" followed by NUL, then h[0] through h[N-1]
  in index order). Stream this computation; never concatenate all payloads or
  allocate a second event batch. Validate routing, key and source identity
  independently. A duplicate's header presence/value is part of equivalence;
  raw value equality alone is not sufficient.
- Zero output: publish one explicitly typed, non-tombstone completion record
  with the source input offset and validated partition/log context, a
  disjoint control key, and no business EventID. The type implies count zero;
  no redundant count/digest. This includes a byte-identical command duplicate
  at a new accepted input offset. Suppressed reconstruction replay and rejected
  commands must never manufacture a completion record.
- Coordinator seam: existing EOI/count checks and `PendingInput.processed`
  gate publication (coordinator lines 466-548). Keep completion state per
  command, not 32 extra bytes in every pending record. Preserve the two
  SPSC rings and single writer. Zero-output and duplicate-command paths
  currently complete immediately (lines 342-371, 505-517); require actual
  control-record ACK before input completion. Reserve publication capacity
  before accepting the duplicate-command path as well. Preserve nonzero ACK
  accounting, publication order, bounds and retry identity, including the
  completion header. The installed librdkafka C++ header-enabled produce
  overload transfers `RdKafka::Headers` ownership only on success; use
  RAII until that transfer and allocate headers only for completion records.
- Consumer seam: resume at a trusted durable anchor, require the next input
  offset and contiguous event indices, verify the whole batch before irreversible
  effects, then atomically commit logical progress, durable Inbox/effects and
  the safe physical resume position. Match historical logical slots and final
  metadata as well as EventID/raw hash; unknown history, conflict, overflow
  or a future command before closure fails closed. An old duplicate cannot
  advance physical progress across a staged command. Resume from the durable
  checkpoint, not a stale group offset. A missing tail without a subsequent
  record leaves progress incomplete. Never acknowledge volatile retry handoff.
- Cost/rollout gate: a nonempty command adds no record and no per-event
  count; only one header plus its encoding overhead. An empty command adds
  one record. Publisher hashing is additional work; consumers can reuse
  existing raw hashes. Current Inbox schemas store physical offsets, not
  logical slots/completion metadata. A versioned migration, atomic checkpoint
  and bounded staging strategy are required, with serialized or conditional
  per-partition checkpoint updates; do not hold an unbounded
  in-memory payload batch or assume a 1,228,801-event close fits one SQL
  transaction. A logical final event need not be physically last after an
  ambiguous async delivery retry (coordinator lines 637-644); prove ordered
  publication/retry or a bounded recovery rule before activation. All five
  consumers must understand the control record/header
  before activation; legacy history cannot be retroactively certified.
  Real Kafka delivery, PostgreSQL atomicity, FIX side effects and p99/peak
  memory remain unverified.

Isolated model evidence, 2026-11-24 (no broker/DB; one partition, capacity
four, trusted contiguous input log, atomic sink transition assumed):
standalone count-only completion RED (2/13 fail), digest GREEN (13/13);
last-event header without digest validation RED (2/13 fail), digest GREEN
(13/13), expanded final model 15/15 PASS, including 20 order-preserving
interleavings of identical owners and 20 of conflicting owners. Cases cover
zero/one/many, physical gaps, missing index/tail/command, mixed batches,
header conflict on equal payload, zero/nonzero contradiction, sticky failure,
bounded slots, old duplicate before pending completion and restart/resume.
The final model hashes incrementally. Logs:
`out/verification/lease-l2-lab-20261124/completion-model-{red,green}-20261124.log`
and `completion-header-{red,green,final}-20261124.log` in the same directory.
The models are disposable, not production regression tests.

**Negative witness retained:** a fully self-consistent wrong batch can arrive
first and be applied before the authoritative batch exposes a conflict. A hash
proves integrity of the received candidate, not authority or semantic truth.
This cannot prove I1 physical execution once, I4 no divergent history, or
prevent stale Broker writes/reverse fencing. External irreversible effects
also need their own durable idempotency. P0 remains BLOCKED; P4 strict physical
gap checks remain deliberately enabled in Query and Market Data until a
source-aligned logical gate passes. Query duplicate-gap test compiled but DB
run blocked; Market Data restored the strict gap guard (2/6 RED against the
relaxation, 6/6 GREEN after restoration), with earlier WIP retained.

#### P4 bounded consumer alternative: Kafka is the payload store

**DESIGN ONLY; incremental application is not atomic whole-command
visibility.** Existing Inbox entries mean applied, not staged. Persistence,
Account, Query and Market Data store hashes but not raw Matching payloads;
FIX already stores raw payloads (respective Inbox migrations). Pre-inserting
ordinary Inbox rows would suppress real effects on replay. Avoid a second
durable payload log, another topic, service or staging table.

For a trusted, contiguous, immutable log lineage, first verify the complete
command and persist its certificate in the existing progress row. Retain
the verified physical start/end, logical input offset, final index and
digest, independently of the applied cursor. Re-read that bounded Kafka
range and compare each canonical slot's raw hash, key/identity, position and
terminal metadata to the verified result **before** applying it. Reuse the
existing per-event atomic Inbox + business effect + applied checkpoint
transaction. Serialize per-partition progress (row lock or equivalent
conditional update) and bind admission to the active certificate. Historical
Inbox entries need durable logical-slot identity and final metadata, including
an explicit receipt for zero outputs. Do not change account.lifecycle.
Only release the verified range / advance the command cursor after all effects
are durably applied; do not commit Kafka progress past unapplied records.
Restart from the certified start, revalidate against the persisted certificate,
and resume the applied cursor. An old duplicate is not evidence of a new
command's completion. Do not treat a certificate identifier alone as proof
of per-record membership or authorize arbitrary bytes on its behalf.

No production buffer/layout is selected. A bounded flat table of 32-byte
raw hashes and 8-byte physical positions costs about 46.875 MiB at
1,228,800 unique slots, excluding container/object overhead; allocating this
per 15 partitions would cost about 703.125 MiB. A digest accumulator alone
is O(1) but cannot validate arbitrary duplicate slots or changed bytes on
the second read. Enforce a real per-consumer concurrency/memory budget or
prove immutable log replay; do not preallocate the maximum on every
partition. Zero/single-output completion can be validated immediately and
does not require a second Kafka read. Multi-output replay adds a read pass,
not a second payload write; measure broker traffic, CPU, lag and p99 before
selecting it. The configured Kafka topic uses delete cleanup, 30-day
retention, replication factor 3 and min ISR 2 (kafka-kraft.yaml:99-107,
200-203,284-285). This is not a retention pin or a proof of unchanged
lineage. Validate topic identity and retained range; fail closed on
truncation, retention, missing records or conflicting re-read.

**Real local PostgreSQL experiment, 2026-11-24.** A private disposable
PostgreSQL 18.6 cluster (repository image is 18.4), Unix socket only, applied
the actual Query V1/V2 schema and temporary candidate columns/index/function.
No Flyway/production migration was changed. Nonzero-command certificate
and ordered applied cursor experiment: RED 4/9 fail without certificate
guard; GREEN 9/9; extended final 11/11 PASS. Actual row locking, unique
logical slot, Inbox/effect/cursor rollback, new connections after commit
and two concurrent connections applying the same slot were exercised.
Three negative witnesses pass by demonstrating a limitation: (1) a validated
command's applied prefix is externally readable before the remaining events
commit; (2) a correct certificate identifier alone admits a supplied wrong
slot hash if the replay verifier is bypassed; (3) a staged ordinary Inbox row
is mistaken for applied and suppresses its effect. The experiment used a
synthetic certificate and business mutation, assumes trusted verified replay,
tests exact-physical-position retry, not late physical duplicates, zero-record
SQL, Kafka membership or real service code. It is not a process-crash or
network-ACK fault injection. The private cluster was stopped and removed.
Logs in the same ignored lab directory:
`inbox-reuse-pg-{red,green,final}-20261124.log`.

**Decision gate:** incremental application reuses existing per-event
transactions and avoids a million-event SQL transaction, but does not
guarantee all-or-nothing command visibility to Query/Market Data/Account
or external FIX. Existing Query transaction timeout is 8 seconds
(QueryProjectionApplicationService.java:12,21). A valid certificate does
not guarantee all later business checks succeed. Do not silently replace
the original atomic Kafka output/offset or strict owner contract with
incremental sink visibility. If whole-command sink visibility is required,
reject this cheaper variant unless a separate safe visibility mechanism is
proven. If strict P0 is solved by an atomic authoritative Kafka publisher,
re-evaluate whether application-level completion metadata is still necessary;
do not stack both solutions by default. P0 BLOCKED; P4 not accepted.

## C++ implementation policy when P0 passes

Before **each** C++ modification, consider Jason Turner style:
RAII ownership with `std::unique_ptr` to `RdKafka::Producer`,
`RdKafka::ConsumerGroupMetadata`, `RdKafka::TopicPartition` and
`RdKafka::Error`; move-only stateful sessions; `[[nodiscard]]`
for fallible work; strong typed offsets vs epoch vs source IDs;
explicit state variants and terminal `noexcept` destructors;
const-correctness and no hidden allocations/locks in matching hot
paths. Preserve the true Kafka C++ ABI, Callback ownership,
Output Ring ACK semantics, deterministic event payload and
the existing public Driver/Coordinator adapter interfaces.

Use the **codebase-design** deep-module seam, **tdd** at the public
Kafka publication/consumption boundary, and a **two-axis
code-review**. The installed `implement` skill declares
`disable-model-invocation: true`; repository guardrails
and narrower permitted skills apply instead. The throwaway
`prototype` skill's branch policy conflicts with the
single-master/no-new-worktree guardrail, so disposable
isolated broker experiments live only in ignored `out/`,
with permanent regression tests retained when independently
valuable. No blanket clang-tidy suppressions or mass reformatting.

## Final acceptance / release gate

Only when P0–P5 have source-aligned evidence may L2 be marked
`IMPLEMENTED + ACCEPTED`: compare output Event/Trade IDs,
Kafka committed offsets, PostgreSQL Inbox/payload hashes, Query,
Risk, Account and FIX reports with deterministic replay, including
both-pod loss, late old-init, unknown transaction ACK and no-Pod
Kafka lifecycle backlog. Check performance/p99 against the
existing matching latency budget. Run the canonical
`verifyAll` only after appropriate runbook preflight and
intentionally reviewed images/namespace, not on a blocked
prototype. Record the complete results and close an owning
Issue only after independently verified acceptance.
