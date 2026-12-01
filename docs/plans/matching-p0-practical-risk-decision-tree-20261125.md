# Matching P0 practical risk and architecture decision tree

Status: **historical design interview and conditional research; strict P0 not accepted**. Date: 2026-11-25.
This record captures the owner's interview answers, source-aligned evidence,
and unresolved questions. The owner selected L2-S feasibility assessment first,
without Apache Kafka source changes; no strict-P0 implementation or acceptance
is established by this interview. It does not change deployment or production code.
Current Local applicability (2026-12-01): examples referring to 15 Matching
replicas/partitions document the original research baseline, not the accepted
five-owner `LOCAL_5_400` topology in ADR-0018. Strict owner-authority
and its evidence gaps still matter for Local; an unapproved L2 alternative
or illustrative counterexample is not itself an executable Local gate.

## Settled root decisions (round 1)

1. **P0 safety remains an explicit requirement while feasibility is assessed.**
   Study L2-S (trusted old-owner quiescence and drain) first; evaluate L2-F
   only if necessary. **Do not modify Apache Kafka's source code.** Before
   committing to an elaborate strict-P0 solution, assess how realistic the
   failure is in this project's actual process, network and deployment model.
   If L2-S cannot satisfy justified requirements, reconsider the **project
   architecture** using Apache/Confluent primary sources, engineering blogs
   and independently written engineering analyses. New libraries/tools are
   allowed as candidates only after reliability, complexity, performance,
   operations and adoption-cost/benefit comparison. No candidate is chosen yet.
2. **Atomic Kafka publication + downstream convergence.** An accepted
   command's entire Matching output and source-next-offset must be atomic
   *within Kafka*. Independently consuming services use durable idempotency,
   replay and recovery and must converge. They need not expose all effects
   simultaneously. ADR 0012 records the resulting architectural trade-off;
   this is a target contract, not an implemented production transaction.
3. **Separate terminology and work.** `P4 Consumer Compatibility` is the
   required cross-service adaptation to Kafka's authoritative visible log.
   An application-level `Command Completion Protocol` is a conditional
   design candidate, not a synonym or an approved new protocol. The accepted
   terms are in the root `GLOSSARY.md`.

## Evidence and realistic threat boundary

| Scenario | Current evidence | Consequence for design |
| --- | --- | --- |
| Normal one-Pod-per-partition operation | `matching-statefulset.yaml` declares 15 replicas mapped to 15 partitions; it is **not** two continuously active writers for each partition (`deploy/k8s/README.md:315-329`). | Overlapping owners are a handover/recovery hazard, not normal steady-state operation. |
| Lease renewal uncertainty | Lease is 15s (`deploy/k8s/matching-partition-leases.yaml`), renewal target 2s (`deploy/k8s/README.md:325-329`), and local admissibility self-fences after 5s (`docs/plans/matching-lease-deadline-and-clock-safety-20261120.md:17-26`). | This reduces the period for **new** local effects, not delivery of effects admitted earlier. |
| Replacement acquisition of a held Lease | The candidate requires a fresh unchanged observation for 15s plus **certified** margin; absent margin, held-owner automatic takeover remains blocked (`kubernetes_lease_ownership_adapter.cpp:290-318,540-550`; lease design document `:28-41`). | Do not model the current default as guaranteed rapid automatic failover. Certifying a takeover margin is unfinished. |
| Ordinary paused process or delayed Kafka request | `partition_ownership_permit.hpp:53-88` limits admission only; the Supervisor releases admission before Kafka I/O (`matching_runtime_supervisor.cpp:290-309`), Driver may commit or enqueue externally (`matching_partition_runtime_driver.cpp:163-168,324-329`), and librdkafka may retain an enqueued copy (`rdkafka_runtime_adapter.cpp:551-563`). A disposable Kafka 4.3.1 wire gate observed a late nontransactional `Produce` append after **simulated** B READY (Q7 second witness below). | A pre-Broker delayed write is now **Broker-confirmed for the isolated Java fixture**, but Native Lease/Pod reachability, production frequency and business divergence remain unverified. |
| Revoked A deliberately rejoins an unrelated Kafka topic/group | Embedded Kafka 4.2.1 negative witness shows A can obtain fresh generation without commands partition assignment, then regress offset 4→2 (`matching-l2-execution-gates-20261124.md:294-313`). The fixture expressly simulates former Lease ownership; A violates the proposed cooperative acquisition rules. | Proves lack of unconditional Broker-enforced non-revival; **does not** prove that unmodified compliant SimpleMatch naturally performs this rejoin. Treat likelihood separately from correctness impact. |
| L2-S drain / hard quiescence | Process termination, Pod deletion and bounded local flush do not themselves certify the terminal state of all requests already accepted by Kafka (`matching-l2-execution-gates-20261124.md:102-156,158-215`). | Seek a stock-Kafka operational authority/drain certificate; do not assume one exists until verified. |

The scenarios above are distinct: an adversarially or incorrectly reactivated
old owner, an honest process with late network I/O, and a permanently crashed
owner require different assumptions and test cases. There is **no measured
production incidence rate** or source-aligned deployment proof for strict P0.
Do not label a counterexample common merely because it can be constructed in
an isolated broker test. Equally, do not discard delayed effects as impossible
merely because the app has no Java garbage collector.

## External engineering references (research inputs, not product proofs)

- Martin Kleppmann, *How to do distributed locking*:
  https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html
  — illustrates stale writers after process pauses or delayed requests; a
  lock-service token needs **enforcement at the protected resource**.
- Apache Kafka KIP-447:
  https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103093950/KIP-447%2BProducer%2Bscalability%2Bfor%2Bexactly%2Bonce%2Bsemantics
  — consumer group metadata fences stale generations when offsets are staged
  transactionally; this is not a Kubernetes Lease authority check.
- Evolution Gaming Kafka Flow, *Kafka single-writer design*:
  https://evolution-gaming.github.io/kafka-flow/docs/kafka-single-writer-design/
  — useful stock-Kafka architectural comparison, but explicitly relies on
  consumer-group generation and **client-side revocation discipline**; its
  documented fence is per member/generation, not a proof that a stale owner
  cannot regain a new generation or that Kubernetes Lease is authoritative.
- Confluent engineering, *Enter the Matrix: A practical guide to exactly-once
  semantics in Kafka Streams*:
  https://developer.confluent.io/blog/guide-to-kafka-streams-exactly-once-transactions/
  — separates Kafka atomic publication from external database effects and
  notes that a Kafka consumer cannot infer whole-transaction completion.
- Kubernetes Leases:
  https://kubernetes.io/docs/concepts/architecture/leases/
  — leader coordination is not automatic external storage fencing.

## Settled second-round decisions

4. **Q4 accepted — Practical failure model.** First evaluate normal, compliant
   production failures: stalls, CPU starvation, partial API/Kafka connectivity,
   delayed admitted RPCs and crash/recovery. Keep deliberately noncooperative
   or incorrectly reactivated old owners as a separate negative-control and
   security/defect category. A broker counterexample is not itself evidence
   of natural reachability or incident frequency. Neither category is silently
   dismissed; analyze its preconditions and possible business damage.

5. **Q5 accepted — Compare safety semantics without weakening P0.** Distinguish
   (a) the present strict prohibition on post-handover old-owner effects from
   (b) a candidate authoritative-history safety contract in which an already
   legitimately admitted old transaction may resolve *before* B becomes READY
   under a proven Kafka recovery barrier. Any change of the strict P0 release
   contract needs separate, explicit review and approval supported by actual
   source-aligned evidence; downstream convergence alone is insufficient.

6. **Q6 accepted — Safety before handover availability.** A partition may
   remain NOT_READY when the old-owner transaction outcome or trusted recovery
   position is unresolved, including when operator intervention is necessary.
   Measure normal automatic recovery latency and intervention cost as separate
   availability/SLO criteria; no numeric deadline or unconditional automatic
   failover has yet been accepted. Never make up a finite Broker drain bound.

## Subsequent owner concern: normal restart and active/passive alternative

The owner **does not want** the candidate topology in which each of 15
independent Consumer Groups subscribes to the full 15-partition topic,
creating up to **225 group–partition assignments** and pausing 14 of each
Group's partitions. **Do not select this design** or treat it as an accepted
implementation. Study simpler architectures with the existing fixed
partition-to-ordinal relationship. Active/passive per partition is a
question under evaluation, **not an accepted change** to ADR 0010.

**Source-aligned normal failure flow:** Kubernetes-mode Matching self-fences
at `last_confirmed_renewal + 5s`, not 5s after the first failed attempt
(`partition_ownership_permit.cpp:198-226`). When the Driver reports
`kFailedClosed` or `kOwnershipDenied`, the main loop writes FAILED and exits
(`matching_main.cpp:532-539`); prior enqueued/accepted Kafka effects may
still complete. A container restart normally occurs inside the **same Pod
UID**, while Pod replacement recreates the Pod with a **new UID**; the
StatefulSet retains its ordinal and PVC (`matching-statefulset.yaml:8-15,
47-58,196-204`). Driver startup replays before admitting live Matching
(`matching_partition_runtime_driver.cpp:31-54`); READY requires Open session
plus valid local Permit (`matching_main.cpp:546-550`). This is a conditional
source path, not validated automatic failover.

**Important recovery liveness gap:** The startup `KubernetesLeaseOwnershipAdapter`
has `previously_confirmed=false` for a new process. Its first acquisition of
**any held Lease**, even one whose `holderIdentity` equals the same Pod UID,
requires a complete unchanged local observation window of `15s + certified
margin` (`kubernetes_lease_ownership_adapter.cpp:622-630,540-550`). The base
manifest does **not** set `MATCHING_LEASE_TAKEOVER_SAFETY_MARGIN_MILLIS`, whose
default is absent (`matching_main.cpp:215-221`); therefore a simple matching
container restart against a still-held Lease may remain indefinitely
NOT_READY, instead of automatically reacquiring and replaying. Merely
special-casing identical Pod UID is **not** a safe correction: the new
process shares Pod identity with the dead old process, but prior Kafka RPCs
and queued publishes can still be unresolved. Distinguish fresh-process
incarnation from Pod UID and require evidence for safe same-Pod recovery.

**Active/passive alternative:** Two Kubernetes candidates per logical input
partition can improve recovery availability only if the passive Pod has no
Kafka publication authority and independent local state. It cannot share the
same ReadWriteOncePod PVC with the active Pod. Promotion still needs trusted
old-owner cessation or a Kafka-authoritative stable transaction/recovery
barrier. If 15 full-sized passive Matching containers each reserve the same
3 CPU/4Gi as the active workload, the main containers alone increase from
45 CPU/60Gi to 90 CPU/120Gi, excluding sidecars and Kafka/Kubernetes overhead.
This is a capacity estimate, **not an actual deployment recommendation**.

**Lower-complexity direction to investigate first:** Keep a single fixed
Matching writer per partition and improve same-Pod restart/replacement,
graceful drain, lease reacquisition, transaction-finalization/recovery and
fail-closed READY gating; prove normal delayed Kafka I/O in isolated tests.
Consider warm standby only if recovery SLO measurements show that the
single-writer rebuild is too slow, or if node outage tolerance explicitly
requires a separately scheduled prewarmed owner. Do not pretend an extra
Pod by itself provides Kafka fencing.

## Settled third-round decisions (2026-11-25)

7. **Q7 accepted — Real wire-level delayed-request experiment.** Use only an
   isolated disposable Kafka fixture and a test-only request gate to retain
   an actual previously sent request across A's local Lease expiry and B's
   recovery decision. Distinguish a request not yet registered by the Broker
   from a previously registered pending transactional offset/EndTxn; an API
   method latch alone is insufficient evidence. A prototype may be discarded
   when the question is answered; permanent regression infrastructure requires
   independent ongoing value. Do not modify Kafka source, production topology,
   the canonical cluster, or the two SPSC rings. Keep evidence explicitly
   separate from a full Native/Kubernetes handover proof.
8. **Q8 accepted — Matching Process Incarnation.** A new execution of the
   Matching binary is a new process incarnation even when the Kubernetes Pod
   UID is unchanged. A process incarnation and an ownership generation are
   different concepts: restart does not grant Lease/Kafka authority; a new
   UUID or PID cannot retroactively prevent the previous incarnation's
   pending or delayed Broker effects. This is presently a domain definition,
   **not approval** for changing Lease schemas, the owner identity wire format,
   or introducing a new authority service. `GLOSSARY.md` records the term.

## Evidence-dependent design frontier (after round 3 and Q7 experiments)

ADR 0010's fixed 15-ordinal/partition/PVC mapping remains in force; the 225
group-partition-assignment alternative was expressly rejected. Process
incarnation is now defined in `GLOSSARY.md`. The isolated wire-level Q7
experiments later in this document have now covered actual pre-Broker delayed
`InitProducerId`, nontransactional `Produce`, transactional `TxnOffsetCommit`,
and `EndTxn` both with a valid old offset stage and in an intentionally
output-only transaction. These are
**Broker evidence**, not a real Lease/native handover, nor new user approval
for production Kafka transactions.

The remaining **factual prerequisites**, not questions to ask the owner,
include an integrated actual Native admission/5s fence and Broker-publish
timeline, recovery while EndTxn is Broker-accepted but terminal markers are
delayed, and enforcement that **every accepted command** transaction must
stage the source offset or abort. The output-only Broker behavior is now
measured, but **a compliant Java producer** after a rejected Offset Staging
must abort rather than convert that failed transaction to output-only commit.
Joined Group Generation was used **only in the disposable protocol tests**;
the production fixed `assign()` consumer has no corresponding Broker
generation. A safe mandatory transactional offset+output publication
interface and a non-revivable broker authority have not been implemented.

Only after these limitations and the cost/performance/operations comparison
are explicit should the next design interview ask whether to change the
strict P0 release contract, introduce independently enforced publication
authority/credentials, or accept unbounded fail-closed recovery. The owner
has **not** approved a relaxation of strict P0 or an automatic topology
change, and neither Q7's narrow positive Broker witnesses nor its negative
witnesses silently change those decisions.

### Stock-Kafka architectural candidates and evidence (not selected)

**A — Existing fixed `assign()` + Lease / L2-S.** Preserves ADR 0010, hot-path
and PVC locality without additional components. It lacks actual Kafka group
generation authority; no verified stock-Kafka API links the Kubernetes Lease
handover to the terminal state of every previously admitted broker RPC.
Safety-first NOT_READY is available but not proof of eventual handover.

**B — Real Consumer Group generation + transactional output/offset + stable
recovery barrier.** KIP-447 allows full group metadata to fence outdated
transactional offset staging, and a read-committed stable OffsetFetch can
wait for pending old offset transactions. Conditional on compliant clients,
single-session frozen-generation admission, no output-only commit and correct
terminal-marker/recovery handling, this merits an isolated proof. `assign()`
  does not join group management; `subscribe()` with one group per fixed ordinal
  would initially receive assignments across all 15 command partitions when
  its sole subscriber, not just partition N. The installed librdkafka 2.12.0
  APIs can return joined-group metadata and stage an offset vector for **N
  only**. An experiment may test processing only N while pausing the other
  14 assigned partitions, but across 15 groups that entails up to 225
  group-partition assignments, requires N-assignment verification after every
  rebalance and is **not** a certified or adopted design. A separate
  membership-only consumer paired with a manually assigned command reader is
  not the documented same-consumer EOS pattern; the broker does not enforce
  that the group member owns the staged partition. A single group with 15
  members likewise does not promise the required stable ordinal-to-partition
  mapping. Kafka static membership alone does not prove a stuck owner is
  fenced after expiry.

**C — Privileged single transactional publisher / external authority.** No
Kafka source change is inherently required, but it introduces an authority
service or inter-process RPC, credential boundaries, a single-writer takeover
and new latency/operational failure modes. It is a higher-cost candidate only
if simpler approaches fail against the chosen safety contract.

**D — Kafka Streams or an external transactional framework.** Its EOS logic is
not a drop-in replacement for SimpleMatch's C++ single-writer order book,
two SPSC rings, fixed-partition PVC recovery or independent QuickFIX side
effects. Adoption needs a whole-system cost/benefit case rather than only
library convenience. Do not infer this choice from the success of Kafka
Streams in Java applications.

Kafka Flow's public *Kafka single-writer design* reports real overlapping
rebalanced owners in its own production environment; this is evidence that
stale processes occur in some systems, **not a frequency estimate for
SimpleMatch**. Its design uses Generation Fencing for snapshot writes and
offset commits, deliberately leaves application output at-least-once, and
notes that stable transactional IDs can spuriously reverse-fence a valid
owner; therefore its recipe does **not** directly satisfy SimpleMatch's
entire-output atomicity or strict no-reverse-fence requirements. Sources:

- https://evolution-gaming.github.io/kafka-flow/docs/kafka-single-writer-design/
- https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103093950/KIP-447%2BProducer%2Bscalability%2Bfor%2Bexactly%2Bonce%2Bsemantics
- https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html
- https://developer.confluent.io/blog/guide-to-kafka-streams-exactly-once-transactions/

**Minimum next evidence:** pin the actual Kafka and librdkafka versions,
use one disposable broker with actual Native admission and joined-group
semantics, inject pause before enqueue, delayed broker-accepted EndTxn, late
delivery and a truly pending transaction, and verify B's NOT_READY barrier,
recovery to committed K, eventual complete Kafka output and no offset
regression. Distinguish whether A must intentionally acquire a new generation
from cases reachable by a compliant old process. Benchmark per-command
transaction latency and broker round trips separately from the matching
core's latency. A test of an assumed state machine is not proof of a
production admission mechanism.

The research method is already agreed in round 1: examine source-aligned
native failover and delayed-RPC traces using disposable Kafka, retain the
existing negative witnesses, evaluate their conditions and likely incidence,
and compare stock-Kafka architecture alternatives and independent engineering
blogs before introducing new components. No source-level Kafka modification.

Dependent later decisions (not yet at the frontier): whether L2-S has a
verifiable stock-Kafka handover barrier in the selected threat model; whether
to replace Kubernetes Lease as publication authority, introduce a single
privileged publisher/gateway, or another library; and whether any
Command Completion Protocol is still needed once authoritative Kafka atomic
publication and consumer recovery have evidence. No production L2/P4
activation is authorized by these open questions.

## Focused verification checkpoint (2026-11-25)

The existing Native target `simplematch_matching_ingress_tests` required no
rebuild (`ninja: no work to do`). A focused `ctest` selection covering
Lease-fenced ownership permits, the Supervisor external-effect guard, and
delayed asynchronous shutdown acknowledgement passed **17/17**, zero failures.
These tests confirm local admission and fail-closed behavior, **not** whether
an already-admitted Kafka request can complete after ownership passes to B.

The existing Testcontainers Kafka **4.3.1** fixture was independently rerun
using `:tools:dependency-tests:txFenceTest --offline --no-daemon` with the
`stableOffsetFetchResolvesPriorTransactionBeforeNewOwnerReplays` test filter.
Both commit/abort parameterizations passed **2/2** (JUnit XML: two tests,
no skips, errors or failures). An unresolved staged-offset transaction withheld
an explicitly stable recovery position; committing it returned next K=2,
aborting returned K=0. The fixture deliberately invokes the previous producer's
`commitTransaction()` or `abortTransaction()` after B has obtained assignment.
Consequently **this is a broker recovery-barrier witness, not a simulated
pre-revocation in-flight EndTxn RPC, actual Native READY transition, or
Kubernetes handover proof**. No fixture-owned Docker containers remained.
No production code, canonical Kafka cluster/registry, or deployment was changed.

**Remaining evidence prerequisite:** the real in-flight `InitProducerId`
window was subsequently reproduced below with a **simulated**, not Native,
  Lease boundary. The current nontransactional `Produce` request was
  subsequently reproduced in a second isolated witness below. Delayed
  transactional `TxnOffsetCommit`/`EndTxn`, terminal markers, and B's actual
  Native NOT_READY guard remain unverified.
The staged-transaction cases above and the newly demonstrated in-transit
request are distinct windows. A stable committed-offset fetch alone does not
certify that no earlier request remains in transit; neither L2-S nor strict
P0 may be marked accepted.

### Q7 first wire-level negative witness (2026-11-25)

A one-shot Java TCP-framed relay was run against **disposable Kafka 4.3.1**
using the pinned Testcontainers Kafka 2.0.5 client fixture. The Kafka
container used an additional listener bound to `0.0.0.0:19092`, advertising
the loopback relay to A; B used the direct Kafka listener. An Admin
`describeCluster` check via A's endpoint observed the relay endpoint in
Broker metadata, guarding against bootstrap-only interception.

- During simulated valid A admission, the one-shot relay reported a **48-byte** Kafka
  `InitProducerId` request (API key **22**, version **5**, correlation **6**)
  reached the relay and was held **before forwarding to Kafka**.
- B independently initialized the **same transactional ID**, committed one
  event and its next input offset, and reported stable committed-next **K=1**
  **before release**.
  A was then marked self-fenced; A made **no additional Kafka API calls**.
- Only after B's simulated READY did the relay forward A's previously
  emitted request. B's subsequent attempted transaction failed with
  `InvalidProducerEpochException`. The log does **not** independently show
  an A-init-success assertion or a post-release committed-offset query.
  The harness reported one held frame and exited successfully.

The wire log is
`out/verification/q7-wire-worker51/corrected.log` (`WIRE_NEGATIVE_WITNESS
PASS hits=1`). A first listener configuration failed because Kafka could
not bind the hostname `kafka:19092`; the corrected fixture binds
`0.0.0.0:19092`. Retained first-attempt/error logs record that failure.
One-shot source and class files were intentionally removed after the run
per the temporary-tool policy; the retained `prototype.sha256` records their
source hash, **not** a retrievable permanent regression test. Fixture-owned
containers were removed after ownership verification; no canonical resources
were used. As the temporary source, executable assertions and raw Kafka
frame bytes were not retained, independent re-execution and full protocol
parsing/causality audit are **not possible from the saved log alone**.
The log's `PROXY_METADATA` and `HELD`/`FORWARDED` lines are instrumented
observations, not a packet capture. The corrected bind address was reported
by the harness author; only the failed `kafka:19092` bind is in a separate
retained broker error log. Relay EOF messages are not a full drain certificate.

**Interpretation:** this is a real *pre-Broker buffered* old RPC, without
calling Kafka again after simulated self-fence. It disproves any proposed
strict no-reverse-fencing guarantee based on a **shared transactional ID plus
point-in-time stable OffsetFetch alone**. It does **not** prove committed
offset regression, post-fence A event publication, a real native Lease
deadline, Native B READY, or the behavior of distinct transactional IDs.
The previously rerun commit/abort tests cover a different window: an old
transaction's offset stage already pending and known to Kafka. Still
unverified: delayed `TxnOffsetCommit`, EndTxn already accepted with delayed
completion markers, and an end-to-end Native handover.

### Q7 second wire-level witness: nontransactional Produce (2026-11-25)

An independent one-shot Java JUnit experiment used disposable Kafka **4.3.1**,
the locked Testcontainers **2.0.5** extra advertised listener, and a local
length-prefixed TCP request gate. Both A and B used independent idempotent,
**nontransactional** Kafka Producers, matching the current Native publisher's
`enable.idempotence=true` and `acks=all` configuration, not claiming the Java
test is itself a Native adapter integration. Kafka broker metadata returned
the local relay endpoint to A, while B communicated through direct bootstrap.

1. During simulated valid admission, A issued one `Produce` for `A-old`.
   The gate logged an entire **136-byte** request frame with protocol API key
   **0**, correlation **7**, and held it before upstream forwarding.
2. After A's *simulated* self-fence (no further A Producer calls), B wrote
   `B-new` directly to the same events partition, committed source group
   next-offset **K=1** via an independent manual-assignment consumer, and
   read stable K=1. Before release, `read_committed` output was exactly
   `[B-new]`. B's READY is **only a test marker**, not a Native status.
3. The gate forwarded the original A frame; A's pending send then received
   a successful ACK for events partition **physical offset 1**. A fresh
   `read_committed` consumer saw **`[B-new, A-old]`** and stable source K
   remained **1**. The test asserted exactly one gated frame.

The actual JUnit report is retained at
`out/verification/q7-produce-wire-20261125/junit-success.xml`, reporting
**1/1 PASS**, zero skipped/errors/failures and the above exact trace. The
Gradle invocation logs are `gradle-run-final.log` and the later final
`gradle-run-verified.log`. Two initial failed fixture
attempts (`gradle-run.log`, `gradle-run-corrected.log`) were harness errors:
an incorrect `Collection.getFirst()` call and replacing Kafka's 9092 exposed
port with only 19092; they were corrected before the successful run and
must not be counted as Kafka correctness failures. An independent read-only
review confirmed the narrow full-frame interception, A's relay metadata,
direct B path and asserted outcomes; it identified a potential prefix-only
inspection flaw. The one-shot source was then tightened to poll for an extra
quiet observation window, and the revised test passed again **1/1**; the
retained JUnit XML and SHA-256 correspond to that final run. The temporary
Java source and its compiled classes have been removed, not retained as
permanent test infrastructure. Disposable fixture containers were confirmed
absent by ownership label. No Production/Native/CI or canonical resources
were modified.

**Interpretation:** A previously **sent but not broker-processed** `Produce`
can append *after* B's point-in-time stable source committed-offset check,
even when A makes no new Producer call after its simulated local revocation.
This is a concrete broker mechanism compatible with the current Native
nontransactional asynchronous queue design, but does not prove that a real
Native process/Pod or its Kafka client follows the exact synthetic timing.
The payloads intentionally differ to expose event ordering; divergent
deterministic Matching business results and downstream non-convergence were
**not** demonstrated. This witness has **no transactional.id, Kafka
transaction, joined group generation, or atomic output/source-offset
commit**. Source K=1 was a separate manual consumer `commitSync`, not a
transactional recovery certificate. It therefore cannot reject a proposed
distinct-ID, generation-fenced EOS protocol on its own, only the assertion
that a point-in-time stable K empties the old nontransactional request path.
The witness neither certifies an application-level recovery barrier nor
closes strict P0. The one-shot source/packet bytes are not retained; the
review inspected the source before removal, but future readers cannot fully
reproduce the experiment from its saved report without rebuilding the fixture.

### Q7 third wire-level experiment: transactional offset and EndTxn (2026-11-25)

Two additional **one-shot, isolated Kafka 4.3.1 / Testcontainers 2.0.5**
experiments used a framed TCP request gate, an A-only advertised listener,
and a separate direct Broker endpoint for B. Test-only consumers used a
**real joined Consumer Group** to obtain and freeze A's complete generation
metadata. This is deliberately **not** the fixed-ordinal production consumer
which uses `assign()` and no joined group generation. It does not change the
accepted 15-Pod/15-partition/PVC mapping or authorize 225 subscriptions.

**Case 1 — EndTxn request held *after* transactional offset staging:**

- A successfully staged one output and source next **K=2** using its valid
  generation, then sent `EndTxn` commit. The proxy held the full **123-byte**
  Kafka API **26**, version **5**, correlation **15** request *before Broker
  processing*. B then joined a newer generation and owned the command
  partition, but its `read_committed` committed-offset query timed out.
  The test kept **B_NOT_READY** rather than treating timeout or previously
  committed K=0 as a safe new owner recovery point.
- After forwarding exactly that old request, A's transaction committed.
  B's stable offset fetch returned **K=2**; it could then replay/recover and
  transactionally publish `B-next` with source next **K=3**. A fresh
  `read_committed` scan returned **`[A-old, B-next]`**. The test asserted
  K=2, K=3, both events and one held frame. The group generation change
  did not retroactively revoke an already staged A offset transaction.

**Case 2 — TxnOffsetCommit request held *before* transactional staging:**

- A had a different transactional ID from B and began an old transaction.
  After allowing prerequisite AddOffsetsToTxn, the proxy held the full
  **337-byte** Kafka `TxnOffsetCommit` API **28**, version **5**, correlation
  **14** request. A's previously valid *frozen* joined-group metadata was
  sent during valid simulated admission, but the Broker had not yet received
  this offset-staging request.
- B joined a newer Group Generation, published `B-authoritative`, staged
  source next **K=4**, committed the transaction and obtained stable K=4
  **before** A's held request reached the Broker. Releasing A's request
  produced `CommitFailedException`. The fixture aborted A's still-uncommitted
  transaction as explicit cleanup: stable next remained **K=4** and the
  only visible event was **`[B-authoritative]`**.

The **combined** source-aligned JUnit report is retained at
`out/verification/q7-transaction-wire-20261125/junit-combined-pass.xml`:
**2/2 tests PASS**, zero skips, errors or failures; complete command output
at `combined-run-01.log`. The independent single-case commands also passed;
their logs are `endtxn-run-01.log` and `txn-offset-run-01.log`. The disposable
test source hash is retained in `prototype.sha256` and the temporary test
source/class files must be removed after source review, per `AGENTS.md`.
Run-owned Docker fixtures are isolated by `simplematch.io/managed-by` and
run-ID labels; no canonical Kafka or Kubernetes resources were modified.

**Evidence boundary:** these are real Kafka request frames intercepted before
Broker forwarding, but the Lease loss and B READY states are *simulated*.
The API-28 result proves a narrow frozen-generation rejection when an old
TxnOffsetCommit has not reached Kafka; the API-26 result proves recovery
waiting when an old Offset Staging is already registered. Neither proves
that all old requests have left the network or that a revoked owner cannot
rejoin using fresh metadata, issue an output-only transaction, or cause
late InitProducerId reverse fencing. The API-26 test holds **EndTxn before
Broker acceptance**, not a Broker-accepted EndTxn whose terminal partition
markers are delayed. No Native Lease, readiness, end-to-end output/offset
atomicity, business-result canonicality or strict P0 acceptance is inferred.

An independent read-only source/spec review checked the one-shot relay
**before removal**, including framed request boundaries, A-only advertised
endpoint, B's separate direct endpoint, joined generations, JUnit assertions,
the synthetic ownership state, and the required old-transaction abort.
The retained SHA-256 matched the inspected source. Remaining test limits:
the gate records protocol key/version/correlation rather than decoding the
entire payload or saving raw packet bytes; bounded event polling cannot prove
absence of all future records; connection retry, Group heartbeat expiry and
network delay can affect timing. In the API-28 case B's stable K=4 is not proof
that B's output was visible **before** A's open transaction was aborted,
because the old uncommitted event may hold back the output partition's LSO.
Also, rejection of A's old TxnOffsetCommit followed by cooperative abort does
not prove that Kafka would reject a deliberately attempted **output-only**
EndTxn commit. All of these remain unverified, not implicit PASS conditions.

Separately, focused **prebuilt Native CTest** for Lease/ExternalEffectGuard/
DelayedAsyncShutdown was re-executed (17/17 PASS, zero failures, 0.18s).
These tests cover the local five-second self-fencing and irrevocable
external-admission boundary; they contain **no real Kafka request gate**
and cannot substitute for a source-aligned Native+Broker handover test.

### Q7 fourth wire-level negative witness: output-only EndTxn (2026-11-25)

An additional one-shot disposable Kafka **4.3.1** full-frame relay experiment
targeted the previously untested **output-only** path. A and B had distinct
transactional IDs; A, while still permitted by the synthetic test model,
published `A-old` transactionally but deliberately **did not call**
`sendOffsetsToTransaction`. The relay captured A's complete **147-byte**
`EndTxn` (API key **26**, version **5**, correlation **13**) and held it
*before Broker forwarding*. The fixture invoked **no further A Producer
method** after the simulated ownership transition; it is not a certificate
that all other possible network activity was drained.

While A's EndTxn remained held, its old joined group member left; B joined
with a newer Consumer Group Generation, transactionally published
`B-current` and committed source next-offset **K=4**. A stable
`read_committed` committed-offset fetch returned K=4 **before release**;
this did **not** certify visibility of B's event. The revised test also
directly asserted that a `read_committed` consumer saw **no event yet**:
the old unresolved A transaction was already at **physical event offset 0**,
and the later committed B event was at **physical offset 1**, held behind
the same partition's Last Stable Offset (LSO).

Only then did the relay forward A's preexisting EndTxn. A's output-only
transaction **committed successfully** without a group-generation check;
source K remained **4**. The final `read_committed` event list was
**`[A-old, B-current]`**, preserving physical Log order. This is visibility
of an old output after the B-side source offset became stable, **not**
physical append of A after B (the earlier nontransactional Produce witness
established that separate ordering phenomenon).

The revised one-off JUnit report is retained at
`out/verification/q7-output-only-wire-20261125/junit-verified.xml`:
**1/1 PASS**, zero failures/errors/skips. Supporting files include
`gradle-run-01.log`, `gradle-run-verified.log` and the final source SHA-256
in `prototype.sha256`. The Java source was independently reviewed before
the last focused LSO-assertion improvement, then the final test passed and
the source/class were deleted as a throwaway fixture. No permanent regression
infrastructure, Kafka source edits, canonical resources or group mapping
changes remain.

**Interpretation / strict limit:** This proves Kafka permits an old
output-only transaction to commit after source K stabilizes under a new
Group Generation because Kafka's `EndTxn` has no consumer group-generation
field. It **does not** demonstrate that a correct Java KafkaProducer which
already received `CommitFailedException` from a stale
`sendOffsetsToTransaction` can then commit that *same* abortable
transaction: the client requires abort. The fixture intentionally
skipped source offset staging; a production-safe transaction protocol must
make that impossible for accepted commands. The test uses **synthetic**
Lease loss and a synthetic B stability point, not Native readiness or
real Kubernetes ownership. Strict P0 remains BLOCKED.

### Native five-second Driver failure propagation (2026-11-25)

An incremental **C++20, test-first** Native slice now uses an injected
atomic monotonic test clock in
`matching_partition_runtime_driver_test.cpp`. A valid Lease accepted
Open@10 and a Resting Order@11, queued exactly one async output while
source committed-next remained **11**, and left a further input@12
unconsumed. Advancing the test clock to exactly **5 seconds** caused the
Permit to irreversibly self-fence, reject fresh external admission and
refuse late renewal. A previously submitted async completion was queued;
this test **does not require or prove that the mock callback was serviced**.

Strengthening the test to require a terminal Driver step first produced a
real **RED** failure: the Driver could return transient
`kPublicationUnavailable` despite already-expired ownership, because an
async publication acknowledgement was denied before the Supervisor's
background fatal state had necessarily propagated. The minimal production
fix in `matching_partition_runtime_driver.cpp` updates **only three
existing failure return branches** (async publish before poll, output
drain, async publish after poll): check existing Coordinator/Supervisor
terminal failure first; otherwise recheck ownership and return
`kOwnershipDenied` instead of a transient backpressure/unavailability
status. Successful hot paths add **no extra mutex acquisition or heap
allocation**, preserve old return classifications for a valid Lease, and
retain the same enum/API and both SPSC rings.

The stronger test then passed (**GREEN 1/1**), the Driver/Lease/Supervisor
focused CTest passed **41/41**, and full `full-native-dev` CTest completed
**186 cases: 184 PASS, two opt-in Broker cases SKIPPED, zero failures**.
The corresponding sanitized configuration focused tests also passed
**41/41**. Logs are retained in
`out/verification/q7-output-only-wire-20261125/native-full-ctest.log`
and `native-sanitize-focused.log`. Changed-line Google clang-format was
checked without reformatting unrelated WIP. An independent source/spec
review found no confirmed P0/P1 regression; async terminal classification
still occurs through non-atomic snapshots, and this does not create a
Broker-side fencing mechanism.

**Evidence boundary (at this earlier checkpoint):** Native five-second
fail-closed and Kafka's late EndTxn/Produce were source-proven **separately**.
Later test-only Native/Broker and Broker-accepted EndTxn marker witnesses
appear below. Neither constitutes actual Kubernetes Lease handover or
the production Broker publication authority required by Strict P0.

### Next Q7 evidence gates: Native wire admission and terminal markers

**Native-to-wire gate (narrow witness PASS, not P0 acceptance):** In an isolated Kafka 4.3.1 run,
inject a manual monotonic clock into the *actual* Native Driver and
`LeaseFencedPartitionOwnershipPermit`, plus the existing
`RdkafkaMatchingEventPublisher`. The A-only advertised listener must deliver
the **entire Kafka Produce API-0 frame** to a bounded test-only TCP gate
while withholding it from the Broker. Do not treat `submit_async()` returning
`kSubmitted`, a librdkafka local queue, or a delayed delivery callback as
equivalent to capturing a wire-level request. At exactly t0+5s, independently
verify irreversible self-fencing, rejection of fresh external admission and
no new Native source commits. Keep the old Publisher alive until the gate
is released: its destructor calls `flush()`, which can send or await queued
work. A direct Broker-connected B actor can establish a **synthetic** stable
K and publish a separate event; it is *not* a second Native Driver or a
Kubernetes Owner replacement. Before release verify no A frame bypassed
the gate; afterwards verify physical Broker offsets, visible payloads and
stable source K. A test that uses the Driver's `RecordingConsumer` validates
only **mock A commits**, not actual Kafka source-offset atomicity. Retain
the fixed 15 ordinal/partition/PVC mapping and target only isolated
partition zero. Evidence must include bounded barriers/timeouts, a run-owned
Kafka fixture, source hash, exact cleanup and an explicit no-P0-PASS label.

**Post-Broker EndTxn marker gate (coarse single-Broker witness PASS;
selective marker interleaving still BLOCKED):** Kafka `EndTxn` (API 26)
and coordinator-to-partition `WriteTxnMarkers` (API 27) are separate
protocol operations. Holding only an EndTxn request before Broker receipt,
its response, or the Producer delivery callback is **not** proof of a
pending terminal marker. An independent review of the exact **Kafka 4.3.1
release source** found in `TransactionCoordinator.scala:673-677` (TV1)
and `:970-974` (TV2) that a successful EndTxn response callback precedes
enqueuing `txnMarkerChannelManager.addTxnMarkersToSend`; this alone
establishes source control-flow ordering, not externally observed ACK
timing. `TransactionMarkerChannelManager.scala:55-109,161-167,236-271,
383-416` builds a separate inter-Broker NetworkClient and groups
destination partition leaders. The previously hypothetical self-connection
via a single Broker's inter-Broker listener has **now been captured** by
the isolated API-27 full-frame Gate, as documented below.

The disposable Testcontainers configuration overrides only its own
`KAFKA_INTER_BROKER_LISTENER_NAME=TC-0`, advertises a TCP Gate via
`host.docker.internal` and forwards to its own broker listener. This
**does not** reconfigure canonical Kafka or production clients. The
captured COMMIT marker covered both `matching.events` partition zero
and `__consumer_offsets` partition zero in **one** request. A separate
2+ Broker experiment is still needed to delay Event markers while
allowing the Source Group marker to complete (and test the reverse),
with verified leader placement, routing and retry coverage. That
**selective** Source-K-stable/Event-LSO-blocked interleaving remains
**UNVERIFIED**; B may remain `NOT_READY` and Strict P0 remains **BLOCKED**.

Protocol reference: https://kafka.apache.org/43/design/protocol/ ;
reviewed Apache release source:
https://downloads.apache.org/kafka/4.3.1/kafka-4.3.1-src.tgz ;
transaction lifecycle reference:
https://kafka.apache.org/43/operations/transaction-protocol/ .

### Q7 Native Driver + Kafka full-frame gate: actual witness (2026-11-25)

The first **integrated** one-shot execution used a genuine C++20
`MatchingPartitionRuntimeDriver`, injected `DriverTestLeaseClock`,
`LeaseFencedPartitionOwnershipPermit` with an exact five-second deadline,
and the production `RdkafkaMatchingEventPublisher` against **disposable
Kafka 4.3.1**. The original Driver test helpers were compiled into a
temporary translation unit against the existing `full-native-dev` static
libraries, without edits to production sources, tracked test fixtures,
CMake or the 15 ordinal mappings. Each test topic had **15 partitions**;
only partition zero was exercised.

After Open@10 and a Resting Order@11, the Driver had one asynchronous
publication pending, a third command@12 remained unread, and the
**recording** source consumer had recorded committed-next K=11. The A-only
advertised listener's TCP proxy captured the complete Kafka **Produce
API 0**, correlation **4**, **481-byte frame**. The Broker had not been
forwarded that frame. After the Java harness explicitly observed the full
frame, it advanced the **same Native manual clock** exactly five seconds:
the Permit was irreversibly `kSelfFenced`, rejected new external admission,
refused late renewal, and the Driver returned an ownership terminal step
with the pending publication and source mock commit list unchanged.

A **separate direct Java Kafka B actor**, not a new Native Driver or real
Kubernetes Lease owner, published `B-current` at physical Event offset
**0** and synthetically committed Source Group next K=**1** on its own
disposable **empty** commands topic. This K=1 is a test-only committed
checkpoint, not an offset derived from any actual B input processing.
Before releasing A's held wire frame, a real
`read_committed` Consumer saw exactly `[B-current]`. Once the gate
forwarded A's previously admitted Produce request, a fresh
`read_committed` Consumer observed exactly two events in order:
`[B-current, A-Native-output]`, physical offsets **0,1**. This is a
bounded consumer observation (including an additional bounded tail), not
proof of no future late records. It sent the actual returned A Kafka
key/value back to the same Native process; the generated C++ Protobuf
parser verified `MatchingEvent.event_id == Kafka key`,
`source_command_id=0198a001-0000-7000-8000-000000000002`,
`source_input_offset=11`, `output_index=0`, `partition_id=0`,
`event_type=ORDER_RESTED`, and `leaves_quantity_shares=100`.
The stable Group K remained **1**. The harness checked
that exactly **one** A API-0 frame had been held and that the Native
process exited successfully after gate release. This is a genuine
**Native Driver + librdkafka + wire + Broker** witness of a late physical
append after Native self-fencing, **not** an EOS transaction or an owner
handover safety proof. Mock A committed-next K=11 and Kafka B K=1 are
intentionally different systems, not one contiguous replay checkpoint.

Actual final-source Gradle execution:
`./gradlew :tools:dependency-tests:test --offline --no-daemon --tests
'com.simplematch.tools.dependencies.KafkaNativeWirePrototypeTest'` —
**1/1 PASS**, including `NATIVE_EVENT_VERIFIED`, after correcting a
fixture-only false alarm that treated an ordinary metadata-socket EOF as
proxy failure. A subsequent attempt to use Protobuf generated Java types
failed **at compilation** because this one-shot Gradle test module does
not depend on that generated classpath; the final test instead reuses
the Native linked Protobuf parser, without changing Gradle dependencies.
The earlier RED was a **test gate classification issue**, not a Native
production regression.
Retained evidence:
`out/verification/q7-native-wire-20261125/junit-verified.xml`,
`gradle-final-run.log`, `build-native-final.log`, `prototype.sha256`, and
`native-focused-ctest.log` (**41/41 PASS**). The one-shot Java and Native
source files and their generated artifacts were removed after independent
review; their SHA-256 values were recorded for provenance.
The fixture used run-owned Kafka labels and Testcontainers lifecycle;
no canonical Docker/kind/registry, Kafka Topics or PVs were modified.

The observed failure mode does **not** show a new Kafka call admitted
*after* the 5-second deadline. The old A API-0 request was already on the
wire while the Permit was valid. Native fail-closed prevents *new local
effects*, but does not revoke that pre-admitted network request. A real
Kubernetes Owner B and an integrated transactional command+offset
protocol remain **UNVERIFIED**. Strict P0 remains **BLOCKED**.

### Q7 Broker-accepted EndTxn vs terminal marker: actual one-Broker witness (2026-11-25)

A new one-shot **Kafka 4.3.1** Testcontainers 2.0.5 experiment intercepted
the **Broker-to-Broker**, not Producer-to-Broker, Kafka API **27**
`WriteTxnMarkers` request. The disposable broker selected the additional
`TC-0` listener with `KAFKA_INTER_BROKER_LISTENER_NAME=TC-0` and advertised
a TCP gate at `host.docker.internal`, forwarding ordinary requests to its
run-owned listener. The test created isolated matching Commands and Events
topics with **15 partitions each** (asserted) and exercised only partition
zero. It seeded six source commands; a real joined Consumer Group acquired
generation metadata and initially committed K=0. A Java transactional
Producer then obtained an ACK for its uncommitted `A-old` output, staged
the same group/source next-offset **K=2** using that generation, and issued
`commitTransaction()`.

The test-only relay read a **complete Kafka API-27 request frame** from
the Broker's inter-Broker connection, decoded the protocol payload and
held it **before forwarding any bytes to the target Broker listener**.
On the final source-aligned run it recorded API **27**, version **2**,
correlation **0**, **146 bytes**, SHA-256 of the Kafka frame without the
length prefix
`3b225eb46f932cb8fccdcd7109eee64b989cf65a5d5e956dfce920d29c64562b`.
The decoded **same COMMIT marker** carried both the target Event
partition zero and `__consumer_offsets` partition zero; the final fixture
asserts both fields, as well as the `COMMIT` result. While this entire
request was still held and the relay's forward count remained **zero**,
A's `commitTransaction()` **successfully returned**. Thus EndTxn success
is inferred from the actual Kafka Producer result, **not** from raw API-26
wire capture; API-27's bytes and target partitions were actually decoded.

During the API-27 hold, the independent `read_committed` Source Group
OffsetFetch **timed out** (1.3-second bounded query), while the Event
consumer's `read_committed` scan returned **no visible event** and its
**directly queried Last Stable Offset was 0**. The harness released the
held Marker request; thereafter the real committed source next-offset
was **K=2**, `read_committed` returned exactly `[A-old]`, and the Event
LSO became **2**. The LSO value includes transaction-control progress;
it does **not** represent two business events. Exactly one target API-27
frame was observed and forwarded in this bounded run; this does not
guarantee all hypothetical retries or future connections are impossible.

Final focused Gradle/JUnit: **1/1 PASS**, zero skips/failures, from
`./gradlew :tools:dependency-tests:test --offline --no-daemon --console=plain
--tests 'com.simplematch.tools.dependencies.KafkaMarkerWirePrototypeTest'
--max-workers=2`. Retained artifacts:
`out/verification/q7-marker-worker39/junit-final.xml`,
`run-final-04.log`, and `prototype.sha256` (source hash before throwaway
removal). Historical first-run evidence and its earlier source hash are
preserved separately as `junit-run-01.xml`, `run-01.log` and
`prototype-initial.sha256`. Independent source/spec review found no
P0/P1 invalid assumption for this **narrow, directly observed marker gap**.
The one-shot Java source and compiled classes were **deleted after independent
review**; only the historical source SHA-256, JUnit and logs remain. The
Broker was run-owned and Testcontainers-scoped, and no matching fixture
containers remained after final inspection.

**Scope and remaining P0 blocker:** This proves Kafka 4.3.1 can respond
successfully to EndTxn while the corresponding **combined** COMMIT markers
are still waiting on the actual Broker-to-Broker TCP path; it also proves
that Event LSO and Source committed-next cannot be declared stable from
the EndTxn ACK alone. It does **not** show a state with Source K already
stable while the Event marker remains held: the single Broker batched both
markers into one request. Nor does it include a competing B generation,
Kubernetes Lease loss, Native Driver, genuine owner handover, arbitrary
network partitions, or production Kafka Transaction integration. A B that
requires a certified stable Source K must remain **NOT_READY** while
OffsetFetch is unresolved. The stricter cross-partition selective-marker
experiment needs a separate 2+ Broker fixture with independently verified
partition leaders, inter-Broker routing and marker delivery. **Strict P0
is still BLOCKED; production transactions remain disabled.**
