# Local Unified Market Data — source-backed complete snapshots and best-effort gRPC

Status: **accepted Local architecture/verification contract** (2026-11-29).
Implementation status (2026-12-01): [#270](https://github.com/WenHsuanYu/SimpleMatch/issues/270)
closed on 2026-11-29 for its scoped Local implementation acceptance; the shared
worktree contains `services/market-data-projection/.../unified/` and the Local
`unified-market-data.yaml` overlay as **untracked WIP**, not committed-base
evidence. The accepted design is no longer an unstarted implementation plan.
Separate [Gate 4](https://github.com/WenHsuanYu/SimpleMatch/issues/267),
[Gate 5](https://github.com/WenHsuanYu/SimpleMatch/issues/268), and
[Gate 6](https://github.com/WenHsuanYu/SimpleMatch/issues/269) remain OPEN;
the #270 issue closure does not establish their source-aligned deployment,
stress, recovery or complete `verifyAll` PASS.
Successor authority: [ADR-0018](../adr/0018-single-five-owner-topology-and-unified-market-data.md)
extends the target topology and Unified Market Data to all source and environment configurations.
This document retains its Local verification scope. It does not authorize other deployments.
Authority: [ADR-0015](../adr/0015-local-portfolio-runtime-and-unified-market-data.md)
and the Local-qualified terms in [GLOSSARY](../../GLOSSARY.md).
Scope: Local five fixed Matching owners / up to 400 Order Books each.
The Standard 15/150 and Staging/Production remain outside this Local verification contract.
ADR-0018 separately retires Standard from the accepted project-wide target.
Authoritative Matching and all critical consumer/admission contracts remain unchanged.

## 1. Ownership and flow

```text
matching.events (5 source partitions; authoritative and retained)
  └─ Unified Market Data Service (one Local Recreate Pod, independent from Query)
      ├─ Kafka Source Reader: complete contiguous offsets, identity validation
      ├─ PostgreSQL transaction: source inbox + Book + last trade/top five
      │  + latest complete Snapshot + internal generation + exact progress
      └─ gRPC Broadcaster: bounded per-subscriber full-snapshot attempts
           └─ bootstrap latest committed Snapshot on every new subscription
```

Query, Risk, Account and Persistence each run one Local `Recreate`
application Pod; there are no Local application PDBs for those services or
the retired Projection. Gateway is separately single and keeps its existing
operator state machine. Critical Risk/Account Kafka Connect keeps two workers
and its existing worker group/connector configuration and durability.

No Local Market Data Connect group, CDC slot/publication/internal topics,
Market Data publication Outbox, second `marketdata.events` topic, separate
Projection/Streamer Deployments, Local Redis Service/Deployment, Kafka
transaction or Market Data admission dependency is allowed in the final
target. A live legacy generation is **not** silently migrated or co-run with
the successor; use a fresh isolated generation and audit retained history.

## 2. Acceptance criteria and independent oracles

**UMD-01 — source completeness and initial boundary.**
For all five assigned source partitions, verify `matching.events` contains
a recoverable full initial-book/session boundary (including expected Open
Barriers where applicable). Persist an exact expected-next Kafka offset,
source identity and provenance. A missing PostgreSQL checkpoint may not
adopt an arbitrary first observed source offset. Process every contiguous
source record, including legitimate no-visible-change records; duplicates
do not double-apply, conflicting identity/bytes or offset gaps fail closed
for Market Data. Independently inspect the Kafka source and PG inbox/progress.
This is the **current non-transactional Matching publisher** acceptance
contract. A future L2 transactional publisher introduces control/aborted
physical positions hidden by `read_committed`; the
[Matching P4 compatibility gate](matching-l2-execution-gates-20261124.md#p4-known-cross-service-compatibility-blockers)
must establish an independently verifiable visibility-aware source/history
contract and real broker replay tests **before** L2 activation. It is not
permission to accept an arbitrary physical gap in current Local UMD.

**UMD-02 — PostgreSQL atomicity and ACK ordering.**
One transaction commits inbox identity, per-record order-book transition,
last trade/top five, latest complete snapshot, internal projection generation
and exact per-partition progress. A Kafka Source ACK is allowed **only after
that PG commit**. Test pre-commit failure, PG commit→Kafka ACK crash,
duplicate replay, invalid identity and lost PG transaction. No durable
progress without the corresponding book and latest view; no twice-applied
business transition on replay. The public gRPC sink cannot hold the source
ACK hostage.

**UMD-03 — complete five-level public update attempts.**
Every newly accepted **visible** Snapshot update triggers an immediate
attempt to send an entire per-instrument protobuf Snapshot to eligible gRPC
subscriptions, rather than periodic batching, only-last-event sampling,
Delta or a separate Kafka publication. Snapshot sequence is ordered by
Instrument Sequence within one internal history, never timestamps.
Attempt does not guarantee client receipt or exactly-once network delivery.

**UMD-04 — race-safe subscription bootstrap and live handoff.**
Every new subscription bootstraps the latest PG-committed complete Snapshot.
Registration, initial read and live fan-out must be version-fenced or
rechecked so a commit concurrent with subscribing does not silently lose
the latest value. Each new stream resets its per-instrument watermark;
stale/duplicate versions and callbacks from older subscriptions are rejected.
Retain bounded queues and terminate/refresh known failing/slow subscribers.

**UMD-05 — failure isolation and non-atomic publish.**
Inject PG commit→gRPC fan-out failure and service crash; clients may miss
intermediate versions, but the latest PG state must survive and be present
after reconnect. Fan-out failure never rewinds committed PG state, causes
double replay effects or becomes a synchronous trading/admission dependency.
No unbounded retry/queue; a known failed stream is not left silently stale.

**UMD-06 — restart, replay, rebuild and generation.**
Ordinary restart retains committed Book/latest/inbox/progress/generation.
Same-history replay reproduces deterministic business state and monotonic
sequence. Full rebuild is explicitly operator-controlled and permitted only
after proving Kafka retention reconstructs the complete initial book.
Quiesce the writer and close old streams, persist a new internal history
identity, then expose the rebuilt latest full Snapshot. Incomplete retention,
identity conflicts or gaps fail closed for Market Data alone; never fabricate
a baseline or reset critical offsets. Public Proto remains unchanged; cross-
subscription numerical sequence comparison after a generation reset is
unsupported. `trading_session_id` is not a generation marker.

**Local-only rebuild acceptance clarification (2026-12-03).** #282 owns a callable,
documented offline rebuild interface and real restricted Kafka/PG/gRPC integration
proof; #285/#268 own the actual disposable Local Kubernetes stop/rebuild/start
procedure and live process-exclusion proof. A single operator entry point should
derive source identity and safety settings from existing verified Local configuration,
not expose independent proof/transaction/byte-limit knobs in ordinary use. Require
explicit target selection and confirmation before mutation; no canonical-resource
authorization is implied. Prove the old writer/process and streams have terminated,
keep its controller at zero replicas and prevent cooperating starts during replacement
using existing database ownership admission. A released lock or zero ready replicas
alone is insufficient. Publish the new persisted generation to the startup configuration
before a verified reconnect. On uncertainty or any failed prerequisite, remain stopped;
never reset critical offsets or auto-reopen trading.

Use a bounded, nontrivial five-partition retained-history workload with committed
prefix, backlog and visible/nonvisible events for #282 correctness. Record actual
record/byte counts and elapsed proof/replay; #267/#285 measure representative Local
load and configured startup/poll/transaction bounds. A production-sized 30-day replay
or calibrated production maintenance SLA is not an additional Local acceptance gate;
existing Kafka retention/capacity, full-source proof and five-owner/400-book stress
requirements remain unchanged. Test failure before mutation, late replay rollback,
and a consequential cleanup/termination failure; verify no silent success, no unsafe
restart and exact owned teardown. No exhaustive cross-product of infrastructure
failures is required. Do not treat deferred or missing evidence as PASS.

**UMD-07 — Local topology and retirement.**
Render exactly one Unified Market Data `Recreate` Deployment plus one each
Query, Risk, Account and Persistence `Recreate` app Pod. Render no Local
app PDB, Redis Deployment/Service, second Market Data Kafka publication
topic, Market Data Connect/CDC/Outbox or orphan jobs/services/config/
NetworkPolicy/connector callers. In the original #270 **Local-only** cutover,
leave Standard resources unchanged; this non-change boundary was subsequently
superseded for the project-wide source/config target by ADR-0018, which owns
global Standard/legacy retirement. Preserve
five fixed owner/Lease/RWOP PVC and partition identities, approved market
reference routing, Kafka three brokers RF3/minISR2, the critical two-worker
Connect group, existing critical source tasks and PG state authority.
Use forward-only versioned Flyway migrations and no dual publisher.

**UMD-08 — distinct critical failure envelopes.**
(A) **Optional Market Data pressure:** in the *same run* verify baseline,
pressure, protection and recovery; in each phase critical admission is
eligible/**OPEN** and real public FIX IOC submission/receipt completes,
with independently audited Risk/Account terminal facts, Matching event,
Persistence effects, FIX Inbox/SENT, correct keys/IDs/progress and no
forbidden quarantine. Market Data never becomes admission dependency.
(B) **Sole critical application Pod fault:** Risk/Account/Persistence
failure may trigger Gateway fail-closed; verify restart/replay/convergence,
no duplicated effects and **only operator-controlled** safe reopen.
Envelope (B) is not evidence that (A) passed. Preserve Query-zero-Pod R18
and retained R19 security/replacement tests.

**UMD-09 — real resource/throughput acceptance without a total GB cap.**
The approved five-owner/400-book stress workload and all applicable
functional/recovery tests must **finish normally**. No unexpected
OOMKilled/cgroup OOM, node MemoryPressure, unschedulable required Pod,
memory-induced restart or resource-instability failure. Record current-source
workload, image/profile, Pod UID, node/phase, cgroup current/peak/OOM,
RSS and concurrent helpers/Jobs/sidecars/rollouts. Keep meaningful **per
container** Requests/Limits and measured headroom. Do **not** use an
aggregate fixed declared-Memory-Limits threshold, including the retired
30,000,000,000-byte condition, as a PASS/FAIL gate. Missing critical
health evidence is UNVERIFIED, not PASS; real resource failure is NO-GO.

**UMD-10 — reproducible evidence and unchanged critical gates.**
Use current-source RED→GREEN tests at existing Kafka/PG/gRPC/application,
Kubernetes and FIX public seams; independently review Standards and Spec,
capture negative controls, source/dependency/image and route identities,
exact cleanup and ticket/gate retros. Do not weaken CI/staticAnalysis,
Native ACK/replay/fencing, critical CDC, Flyway, R18/R19, real FIX,
clean-source guard or final unfiltered `verifyAll`. Retired CDC-only
or hot-takeover tests are **RETIRED** for this Local design, not PASS;
replace retained requirements with independently observable oracles.

### 2026-12-05 Local-only Gate 4–6 proportional acceptance amendment

This amendment governs the proof *density* of [#267](https://github.com/WenHsuanYu/SimpleMatch/issues/267),
[#268](https://github.com/WenHsuanYu/SimpleMatch/issues/268),
[#269](https://github.com/WenHsuanYu/SimpleMatch/issues/269), and the related
[#271](https://github.com/WenHsuanYu/SimpleMatch/issues/271) Risk authorization
verdict. It supersedes contrary requirements above only for repeated E2E
execution and evidence granularity. All core functional, security, ownership
and current CI requirements remain binding. [#270](https://github.com/WenHsuanYu/SimpleMatch/issues/270)
is a CLOSED historical focused implementation; no retrospective PASS is granted.

- **Gate 4 — one real selected stress campaign.** Actually complete the
  approved five-owner/400-book Local load and relevant journal, health and
  recovery checks; no synthetic smaller substitute. Preserve the selected
  three-broker RF3/minISR2 and two-worker critical Connect configuration,
  five owner/Lease/PVC mappings and all run-owned cleanup guards. Observe
  workload and node identity/readiness/restarts, meaningful container
  Requests/Limits, relevant cgroup current/peak/OOM and process RSS, and
  Node MemoryPressure. Incidental helpers and JVM internals need focused
  diagnostics when consequential; no all-JVM jcmd/NMT requirement, blanket
  per-second telemetry census, parallel monitoring service or second
  stress campaign in Gate 5/6. A decisive missing reading is UNVERIFIED;
  actual OOM/resource instability is NO-GO.
- **Gate 5 — real optional-versus-critical failure proof, no Cartesian E2E
  matrix.** Retain baseline, UMD impairment, protection and restored/reconnected
  phases with authentic OPEN/eligible Gateway evidence in every phase.
  At minimum, a real public FIX IOC/trade during **UMD impairment** and
  another **after UMD recovery** must each reach authoritative Matching,
  durable Risk/Account/Persistence effects and QuickFIX delivery with
  verified identities and no unintended quarantine. The baseline may reuse
  genuine same-source transaction evidence; the protection phase need
  not replay the entire trade and every DB query merely for repetition.
  In a separate scenario, fault one representative sole critical Pod and
  demonstrate Gateway fail-closed, durable restart/replay and
  operator-controlled reopening. Other critical-owner cases retain
  their existing focused tests, and R18/R19 assertions can cite
  equivalent source-bound owners. #282 owns UMD low-level offset,
  transaction/ACK, gRPC and offline-rebuild negative cases; #285 owns
  deployed operator stop/rebuild/start exclusion. Do not replay every
  component failure in Kubernetes or treat synthetic FIX probes as trades.
- **Gate 6 — one complete final run, not duplicate certificates.** Actual
  prior Gate 4 and Gate 5 PASS verdicts are prerequisites. One unchanged,
  unfiltered, committed-source `verifyAll` execution with every configured
  test owner and exact owned cleanup can supply both #269 and #286 when
  the run, source, inputs and assertions match. Reuse compatible earlier
  stress, fault and health evidence rather than repeating the same Local
  cluster workload for bookkeeping. No extra signed-review service,
  independent attestation database or arbitrary production-scale
  benchmark is required; independent attributed Standards/Spec reviews,
  retro and existing run identity/provenance evidence still apply.
- **Risk append-only verdict.** #271 independently accepts a real
  restricted Runtime's pre-observation Outbox INSERT and rejection of
  UPDATE/DELETE/TRUNCATE, including effective role separation. Its
  transaction/CDC/replay proof may reuse exact-source #277/#276 tests
  when those scenarios are actually covered; there is no second
  implementation, CDC cluster or full `verifyAll` requirement for
  independent ticket bookkeeping.

This is a proportional Local acceptance policy, **not** an authorization
to change existing `verifyAll`, `verifyCdc`, Native/Java/static-analysis
gates, disable safety checks, certify a mismatched source, deploy or
touch canonical/shared infrastructure. The retired `STANDARD_15_150`
architecture is not a current acceptance target under ADR-0018.
These choices follow [Kubernetes development/production distinctions](https://kubernetes.io/docs/setup/production-environment/),
[Kubernetes resource enforcement](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/),
[Google's test pyramid](https://testing.googleblog.com/2015/04/just-say-no-to-more-end-to-end-tests.html),
and [Google SRE on simplicity](https://sre.google/sre-book/simplicity/).

## 3. Workflow and dependencies

1. This ADR and specification become **effective contracts before any new
   implementation authorization**. GitHub successor tasks replace the
   historically incomplete #245/#252–#254 Local CDC objective; #246–#251
   closed evidence is preserved, not upgraded to successor evidence.
2. Implement source/PG transaction and exact offset first; then latest-view/
   gRPC subscription handoff and generation; then Local-only manifest and
   forward-only schema cutover, preserving existing functionality until an
   isolated new generation can be verified. A startup without complete
   source history must fail closed.
3. #267 Gate 4 verifies the rendered target and **actual** selected stress
   and resource health, with no fixed global GB cap. #268 Gate 5 may execute
   only after Gate 4 **PASS** and owns the four-phase real FIX oracle plus
   Unified Market Data recovery and R18/R19. #269 Gate 6 owns current-source
   complete `verifyAll` with its original guard. None of these can
   inherit an automatic PASS from removing historical memory or CDC AC.
4. Rollback is a fresh isolated generation with verified source retention,
   schema and publication obligations. Never auto-dual-publish, bypass
   forward-only Flyway, delete shared critical slots/volumes, reset
   critical offsets, touch canonical cluster/registry or auto-open trading.

## 4. Scope and status

The old CDC [ADR-0013](../adr/archive/0013-market-data-cdc-publication.md)
and [Market Data CDC spec](archive/market-data-cdc-publication-spec.md) remain
historical records. The #270 Local implementation scope closed, while
project-wide source retirement and remaining Local Gate 4/5/6 require independent
acceptance. This plan does not certify those gates. Standard 15/150,
Staging/Production and their legacy adapters are outside this Local-only
verification scope; ADR-0018/0019 separately own project-wide retirement.
