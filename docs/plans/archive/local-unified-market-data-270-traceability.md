# Issue #270 — Local Unified Market Data implementation traceability

Status (2026-11-30): **GitHub Issue #270 CLOSED (completed), its 10/10 implementation/focused AC checked; latest-source r29 disposable Local5 focused run PASS** (`status/assertions/diagnostics/cleanup=PASS`). The original r27 FAIL and historical r28 PASS remain preserved. Current-source Gate A, r29 Gate B, independent final Standards and Spec source reviews, exact cleanup, and Ticket Retro have complete retained evidence. The formal [Issue #270](https://github.com/WenHsuanYu/SimpleMatch/issues/270) closure explicitly **does not** certify #267/#268/#269, full JVM NMT, deployed visible gRPC/sink-crash, operator generation rebuild, or actual commit→ACK process kill. The dated legacy matrix below is historical, not the current verdict.
Authority: [ADR-0015](../../adr/0015-local-portfolio-runtime-and-unified-market-data.md),
[accepted successor specification](../local-unified-market-data-spec.md), and
[GitHub Issue #270](https://github.com/WenHsuanYu/SimpleMatch/issues/270).

## Current-source and deployed evidence matrix (2026-11-30)

This matrix distinguishes **demonstrated behavior**, **deployment coverage** and **unverified scope**. A focused result does not certify every aspect of a broader AC. The final current-source r29 verdict is retained in `out/verification/market-data-unified-270-focused-20261130-r29/summary.json`; r28 remains a valid historical source-bound result but does not certify the current executable delta.

| Contract | Current focused/source-backed evidence | Limit or follow-on evidence owner |
| --- | --- | --- |
| UMD-01 | **r29 latest-source focused Live PASS:** five raw partition-0 through partition-4 offset-zero Open Barriers, independently frozen Kafka→PostgreSQL active Inbox/progress/exact prefix/provenance, event ends `[0,0,0,0,2]`, one active generation; production startup rejects duplicate/noncanonical command UUIDs via genuine RED→GREEN | Full 30-day retention and restart/rebalance scan latency calibration remains unmeasured; no all-five-nonempty load claim |
| UMD-02 | Real Kafka/PostgreSQL V6 transaction, ACK exception/redelivery, duplicate/conflict and restart/rollback component tests, r29 physical Persistence/Account/FIX correlation and exact Kafka↔PG histories | Actual deployed process termination at commit→ACK seam not exercised; component fault injection is not a deployed crash |
| UMD-03 | Source-backed five-partition EmbeddedKafka `ORDER_RESTED` → PostgreSQL committed five-level protobuf → real TCP gRPC bootstrap/live integration with five bids/five asks and independent price/quantity/source checks, 1/1 PASS | r29 deployed FIX IOCs emitted nonvisible `ORDER_CANCELLED`; independently deployed visible gRPC publication still unverified |
| UMD-04 | Actual TCP bootstrap at sequence 5, live sequences 6–10, reconnect bootstrap at sequence 10; bounded in-process handoff/slow-client/stale negative tests | No deployed registration-versus-commit race injection; TCP normal reconnect is not server-crash proof |
| UMD-05 | Publisher failure/ACK-after-PG negative component tests; durable latest reconnect observed over actual TCP and source progress continues | No deployed sink/server crash/reconnect under fault; client TCP reconnect is not publisher process failure |
| UMD-06 | **r29 latest-source** Unified Pod 1→0→1, durable source catch-up and same PG generation; real PostgreSQL rebuild semantic replay/rollback, source retention, generation and quiescence component negative tests | Full deployed operator rebuild with distinct-generation transition remains unverified |
| UMD-07 | Local5 rendered resources, independent Standard15 manifest tests, forward-only V6 Flyway and **r29 six completed live Flyway migration Jobs**, owned image provenance and Kafka RF3/minISR2 | #267 independently owns full selected target/stress; no Standard live deployment was performed |
| UMD-08 | **r29 latest-source focused Live PASS:** Unified Pod outage with real public FIX accepted/Matching p4 off1/event p4 off0/critical downstream once and FIX `SENT`; Persistence Pod outage with real second FIX rejection, zero additional Risk admission and unchanged Matching command end, then recovered accepted command p4 off2/event p4 off1/Persistence/Account once/FIX `SENT`; Gateway remains operator-paused despite `OPEN_ELIGIBLE` | #268 independently owns full four-phase OPEN/eligible FIX certification, not inherited from this focused case |
| UMD-09 | **r29** per-container cgroup/RSS, UID/node/phase for 22 sampled containers, all observed cgroup `oomKillCount=0`; Local requests/limits/NMT configuration instrumented | Nine JVM observations remain `UNVERIFIED` due to absent diagnostic facilities (`PARTIAL_JVM_UNVERIFIED`); full five-owner/400-book load and strict resource certification belong to #267 |
| UMD-10 | r27 original FAIL and true FIX report-order RED→GREEN preserved; initial production source UUID RED→GREEN 2→0 failed tests; current-source Gate A 137 tasks PASS, Projection 137/137, manifest 26/26, **r29 focused Live 76 tasks/JUnit 1/1 PASS**, 13/13 image receipt plus approved helper, exact 4 owned nodes/4 volumes absent, independent Standards/Spec final source review and Ticket Retro complete | #269 unfiltered clean-source `verifyAll` is separately owned; checkable source/evidence limitations above remain expressly UNVERIFIED, not promoted to PASS |

Current focused pre-r29 source fingerprints were independently recomputed from uncommitted tracked and untracked inputs with the source selection in `KubernetesSource.java`: runtime (773 files) `93f1e5b874bd9e02fcd7d04906ee37ef9fb3824db09f151af69f1265c2eb4ac8`; verification (1,280 files) `44648f05ffb99f2d84850a7955d892437676d867dcb02d6636638feef005a662`. The receipt is `out/verification/market-data-unified-270-closure-20261130/source-fingerprints-pre-r29.json`. Gate A after the two-case source fix and new TCP test: `/tmp/simplematch-270-closure-gateA-20261130-r2.log`, 137 tasks, exit 0. Precise scope and prior Standards/Spec findings are retained in `out/verification/market-data-unified-270-closure-20261130/PRE-FIX-FINDINGS.md`; Ticket Retro is in the same evidence directory.

### r29 independent post-run provenance, evidence and cleanup

- `out/verification/market-data-unified-270-focused-20261130-r29/summary.json`: run `a7f33ae4-88c9-4757-b4bf-a50983384705`, all `status/assertions/diagnostics/cleanup=PASS`, `primary_failure/cleanup_failure/diagnostic_failure` empty. Original Gradle log `/tmp/simplematch-270-focused-live-20261130-r29.log`: **76 actionable tasks, 23 executed, BUILD SUCCESSFUL in 27m 53s, exit 0**. JUnit XML `UnifiedMarketDataIsolationKubernetesTest`: 1 test, 0 failure/error/skip.
- `preflight.json` records explicit disposable `LOCAL_5_400`, runtime source `93f1e5b8...` and verification source `44648f05...`. After the run, the full runtime (773 files) and verification (1,280 files) fingerprints were **independently recomputed and exactly equal**, including executable untracked source. `out/kubernetes-build/market-data-unified-270-20261130-r29/inputs.json` stage `IMAGES_BUILT` and the 13 run image configuration identities exactly match `image-identities.json`; one extra approved Local Path helper is intentional. `workload-image-identities-before-admission.json` and `after-business.json` each contain 39 ownership/config observations.
- `unified-isolation/kafka-initial-open-barriers.json`: five genuine distinct canonical UUID-keyed `matching.commands` records, partition 0–4 each at offset 0. `unified-isolation/kafka-postgres-source-completeness.json`: exact retained source/PG reconcile for all five partitions, `matching.events` ends `[0,0,0,0,2]`, active PG generation `dbad202c-399c-4e28-96e0-a193dab190c3`, per-offset ID/bytes/position and prefix/provenance agreement; no artificial expectation derived from a projection-produced field.
- `unified-isolation/public-fix-critical.json`, `critical-fenced.json`, `critical-replayed.json`, `source-replayed.json` and `gateway-critical-restored.json`: true FIX submission, physical command/event, Risk/Account/Persistence and Inbox/SENT observations, a distinct critical failure rejection without admission/command advancement, subsequent recovery without duplicate effects, and paused operator gate even when recovered readiness is `OPEN_ELIGIBLE`.
- `local-memory-after-business.json`: 22 cgroup/RSS observations, zero sampled OOM kills, exactly 2 JVM `MEASURED`, 11 `NOT_APPLICABLE`, and 9 `UNVERIFIED`. This cannot be converted into full JVM/NMT or #267 stress certification.
- `ownership.json` records exactly **four run-owned Kind node IDs and four run-owned node-volume IDs**. Independent post-run `docker ps -aq --no-trunc`, `docker volume ls -q` and `kind get clusters` checks found all eight owned IDs absent and **no Kind clusters present**. No broad prune, shared resource deletion, registry cleanup, canonical cluster/registry mutation or Staging/Production action occurred.
- `out/verification/market-data-unified-270-closure-20261130/` retains original RED/GREEN and all Gate logs, JUnit copies, `FINAL-R29-FACTS.json`, `PRE-FIX-FINDINGS.md`, `FINAL-SOURCE-REVIEWS.md`, `TICKET-RETRO.md` and SHA256 manifest. The source-only two-axis verdict is **no newly confirmed P0/P1/P2 implementation defects**, with explicit operational measurements and deployment-coverage limitations retained.

## Historical 2026-11-29 scope and verification matrix (preserved)

| Requirement | Current-source owner / prospective public seam | Independent oracle and negative control | Status |
| --- | --- | --- | --- |
| UMD-01 Source completeness | `UnifiedSourceBoundaryVerifier`, `UnifiedRetainedEventHistoryVerifier`, `UnifiedSourcePartitionAssignment`, `UnifiedSourceHistoryFingerprint`, V6 PG prefix and per-position Inbox | Five raw Open Barriers+event in embedded Kafka; Kafka retained history and PG Inbox/progress exact prefix and source-input provenance comparison; negative missing/extra/conflicting Inbox rows, changed input provenance, replaced history/retention/end checkpoint; independent deployed all-partition oracle still requires a source-bound Live run | **FOCUSED PASS / deployed UNVERIFIED** |
| UMD-02 PG atomicity | `UnifiedMarketDataProjectionService`, `JdbcUnifiedMarketDataProjectionStore`, V6 Flyway; listener ACK after project | PostgreSQL transaction rollback/duplicate/no-visible/conflict/trade/terminal and durable prefix tests; Kafka source ACK failure unit test; no simultaneous real broker+PG crash/restart | **FOCUSED PASS / crash E2E UNVERIFIED** |
| UMD-03 Complete snapshot attempts | PG result → `MarketDataSnapshotEncoder.snapshot` → bounded gRPC publisher | Complete public protobuf bootstrap/live focused test, no CDC Outbox writes; real cross-service attempt chronology not deployed | **FOCUSED PASS / deployed UNVERIFIED** |
| UMD-04 Bootstrap/live handoff | `MarketDataSnapshotBroadcaster` register-before-bootstrap, PG committed latest, sequence watermarks | Real in-process gRPC bootstrap/live test, negative slow/duplicate handling in retained broadcaster tests; no Local Pod cross-client concurrency certification | **FOCUSED PASS / deployed UNVERIFIED** |
| UMD-05 Sink failure isolation | Kafka listener commits PG, attempts public fanout, then ACKs; strict gRPC termination fence | Failed publisher unit test, ACK-throws-after-visible-notification negative, strict gRPC shutdown and reconnect tests; real crash/fanout fault cycle not exercised | **FOCUSED PASS / crash UNVERIFIED** |
| UMD-06 Restart/rebuild | Authenticated Unified-only controller, quiesced writer, complete retained prefix proof, rollback-only full Book semantic replay preflight, distinct persisted generation | Controller cross-mode negative, persisted restart, MockConsumer history, real Testcontainers PostgreSQL impossible Trade rollback preserves original generation/Book/latest; no deployed operator full rebuild | **FOCUSED PASS / deployed UNVERIFIED** |
| UMD-07 Local render and schema | Local Kustomize 78 resources, Staging/Production 90 each, additive V6 Flyway and separate Local Kafka/critical Connect NMT patches | 26/26 manifest tests including Local Query selected 5/400 profile and explicit broker/Connect NMT; all six Flyway jobs and Open Barriers completed in r7/r8/r9; critical Connect2 and Standard history unchanged | **RENDER/Flyway PASS / final business live UNVERIFIED** |
| UMD-08 Critical fault seams | Dedicated run-owned `verifyKubernetesUnifiedFocused`, public FIX/Risk/Account/Matching/Persistence/Unified and critical recovery observers | r2/r3/r4/r6/r7/r8 stopped at setup/identity safety checks before business assertions (original summaries FAIL, diagnostics and cleanup PASS); r9 interrupted with no summary, dedicated identity-matched cleanup PASS; r5/r10 deliberately stopped before kind; no positive fault-cycle oracle yet | **SOURCE/ORACLE READY / business live UNVERIFIED** |
| UMD-09 Resource safety | Per-container requests/limits, cgroup/RSS/UID/Node observers, bounded gRPC; Local Kafka broker and critical Connect set `KAFKA_OPTS=-XX:NativeMemoryTracking=summary` | Real earlier core cgroup/RSS/OOM samples; r6 Connect NMT-disabled was marked `PARTIAL_JVM_UNVERIFIED`; new NMT manifest 26/26 PASS but actual JVM activation/overhead unverified. Kafka image `jcmd` absent; #267 strict policy and no-OOM checks preserved | **CORE METRICS HISTORICALLY OBSERVED / NMT DEPLOYED UNVERIFIED / load UNVERIFIED** |
| UMD-10 Review and evidence | Java/PG/embedded Kafka+PG/gRPC/manifest/quality tests, focused disposable fixture, SHA and dual-axis reviews | Query 371/371, Projection 131/131, Kubernetes non-live 170/170, manifest 26/26; final aggregate `/tmp/simplematch-270-kafka-nmt-aggregate-final.log` EXIT0; latest NMT incremental Standards P0/P1/P2=0/0/0, Spec P0/P1=0/0 with two residual operational P2s; r9 owned orphan cleanup evidence, r10 pre-kind abort | **NON-LIVE QUALITY PASS / final live and source-hash acceptance PENDING** |

## Current-source component evidence (not full Gate certification)

The reproducible evidence ledger is in
`out/verification/market-data-unified-270-20261129/` and contains test logs plus
SHA-256 hashes of current source/manifest/contract files. The following commands
were executed on `master` HEAD `2e76db1f` with current dirty WIP intact:

| Command / oracle | Result |
| --- | --- |
| `export KAFKA_OPTS="$KAFKA_OPTS -XX:NativeMemoryTracking=summary"; ./gradlew :tools:kubernetes-tests:check :tools:kubernetes-tests:manifestTest :services:market-data-projection:check :services:query-service:check --offline --console=plain` | Exit 0 (`/tmp/simplematch-270-kafka-nmt-aggregate-final.log`); Query 371/371, Projection 131/131, Kubernetes non-live 170/170, manifest 26/26, Checkstyle/PMD/SpotBugs PASS |
| `./gradlew :services:market-data-projection:test --tests 'com.simplematch.marketdataprojection.unified.kafka.UnifiedRawKafkaBrokerTest' --offline --console=plain` | Exit 0 (`kafka-pg-ack-integration-r1.log`); embedded five-partition Kafka source, PostgreSQL transaction, injected ACK exception/redelivery; not a live process crash |
| `./gradlew :services:market-data-projection:test --tests 'com.simplematch.marketdataprojection.unified.grpc.UnifiedMarketDataGrpcConfigurationTest' --offline --console=plain` | Exit 0 (`grpc-generation-real-r1.log`); actual in-process gRPC old-stream closure/new-generation bootstrap |
| Expanded official `:tools:kubernetes-tests:spotbugsTest` | Exit 0, latest XML has **0 BugInstance**, **0 errors**, **0 missing classes**, both `UnifiedMarketDataIsolationKubernetesTest` and `KubernetesUnifiedMarketData` present; prior negative report had a real null-path finding, now fixed |
| `./gradlew verifyKubernetesUnifiedFocused -PkubernetesMode=disposable -PkubernetesRetain=false -PkubernetesTopologyProfile=LOCAL_5_400 ...` | r2/r3/r4/r6/r7/r8 ended FAIL before business checks, each with original assertions FAIL, diagnostics PASS, cleanup PASS; r8 reached workload readiness and found OCI empty-config attachment inconsistency, fixed RED→GREEN. r9 lost its session after Kafka Connect/Query readiness, with no summary and subsequent exact-target manual cleanup PASS. r5/r10 stopped before kind. The r10 shared-coordination ACL blocker was subsequently resolved; r14 and r15 have separate results below |
| Query profile startup RED→GREEN | `/tmp/simplematch-270-query-profile-red-r1.log` failed compile (missing explicit selected-profile loader constructor), `/tmp/simplematch-270-query-manifest-red-r1.log` 1/25 FAIL (Query Local topology env absent), `/tmp/simplematch-270-query-profile-green-r1.log` both GREEN. Query loader old three-arg Standard retained; new explicitly selected profile enforces mounted checksum/day/routing; Query Spring bean injects existing profile, Local Query-only `SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE=LOCAL_5_400`; Standard manifests remain unchanged |
| Focused image-probe RED→GREEN | `/tmp/simplematch-270-image-probe-red-r1.log` 1 of 4 FAIL, `/tmp/simplematch-270-image-probe-green-r1.log` exit0; bounded Java CNB 1Gi only, other probes 512Mi, Local planner source updated |
| Focused CRI argument-order RED→GREEN | `/tmp/simplematch-270-cri-inspect-red-r1.log` 1 of 4 FAIL, `/tmp/simplematch-270-cri-inspect-green-r1.log` exit0; exact `crictl inspect -o json <runtime>` with physical CRI container identity; initial aggregate PMD TooManyMethods and Checkstyle warning were fixed before final aggregate EXIT0 |
| Focused JVM diagnostic classification RED→GREEN | `/tmp/simplematch-270-jvm-partial-red-r1.log` compile EXIT1 (five missing-symbol diagnostics), `/tmp/simplematch-270-jvm-partial-green-r1.log` EXIT0, `/tmp/simplematch-270-jvm-partial-aggregate-r2.log` EXIT0; #270-only `PARTIAL_JVM_UNVERIFIED` requires measured core plus precisely identified absent `jcmd`, strict default rejects same input, missing cgroup and unrelated JVM errors reject |
| Focused Kafka Connect NMT policy RED→GREEN | `/tmp/simplematch-270-nmt-scope-red-r1.log` compile EXIT1 (four missing-symbol diagnostics), `/tmp/simplematch-270-nmt-scope-green-r1.log` EXIT0; `/tmp/simplematch-270-nmt-aggregate-r1.log` aggregate EXIT0; only new #270-focused diagnostic policy can retain exact `kafka-connect` NMT disabled with PID1 heap output, full core metrics and exact NMT-disabled native response, never `MEASURED`; STRICT/old tool-only policy and malformed or unrelated NMT errors reject |
| OCI empty attachment RED→GREEN | `/tmp/simplematch-270-r8-attachment-red.log`: 16 tests/1 failure; `/tmp/simplematch-270-r8-attachment-green.log`: 16/16 PASS; only subject-verified nonrunnable OCI attachment may carry an SHA-checked empty config, runnable image identity remains strict. Standards 0/0/0, Spec P0/P1=0/0, nonblocking attachment-subject metadata P2 |
| Kafka JVM NMT test environment RED→GREEN | `/tmp/simplematch-270-kafka-nmt-manifest-red.log` 1 test failed (KAFKA_OPTS missing), `/tmp/simplematch-270-kafka-nmt-manifest-final.log` 26/26 PASS; Local-only broker and critical Connect Pod env, and invoking-shell `export KAFKA_OPTS="$KAFKA_OPTS -XX:NativeMemoryTracking=summary"`; first expanded aggregate discovered incorrect Standard Connect absence assumption, corrected to assert no Standard override; final aggregate Exit0; runtime activation and native overhead not yet measured |
| Independent Kafka event key RED→GREEN | `MatchingEventObservationMainTest` initially failed 2/7 on null, changed and short physical keys, including a record with unrelated command ID; current-source test 7/7 PASS. The independent `ConsumerRecord<byte[],byte[]>` observer now rejects raw key != 32-byte Event ID before command filtering and includes `recordKeyHex` in source evidence. Production transport validation remains unchanged |
| Explicit Local/Standard Command Observer topology | A real five-partition Embedded Kafka fixture exercises `MatchingEventObservationMain.main` with `--commands-before`, explicit `LOCAL_5_400`, a physical UUID-keyed command and raw 32-byte Event ID keyed event; mismatched command boundary or `STANDARD_15_150` against physical five-partition metadata fails closed. Legacy unspecified profile remains Standard 15; `MatchingEventObservationMainTest` focused run EXIT0 (`/tmp/simplematch-270-topology-green-r2.log`). The first attempt failed during test initialization because Spring's Log4j-to-SLF4J bridge conflicted with the verifier's Log4j2 binding; test-runtime bridge exclusion resolved it without changing production logging |
| UMD-01 independent Kafka→PG Inbox reconciliation RED→GREEN | Embedded five-partition Kafka and real PostgreSQL/Flyway fixture: deleting the committed physical Inbox record while preserving the exact checkpoint previously produced one failed assertion (`/tmp/simplematch-270-inbox-red.log`); changing `source_input_offset` without modifying event ID/payload/PG progress similarly failed (`/tmp/simplematch-270-provenance-red.log`). Source-level fixes now paginate PostgreSQL Inbox positions, require exact contiguous positions/active generation/no future rows, recompute the existing canonical SHA-256 prefix and independently attest source-input provenance against retained Kafka bytes; both real broker tests GREEN (`/tmp/simplematch-270-inbox-green.log`, `/tmp/simplematch-270-provenance-green.log`), and `:services:market-data-projection:check` EXIT0 (`/tmp/simplematch-270-projection-check-final.log`). This is a component proof, **not** a full deployed five-partition reconciliation claim |
| Independent UMD-01 deployed Kafka→PG oracle readiness | `KafkaObservationSession.RawEventPage`, `MatchingEventsSourcePageReader`, `KafkaObservationHttpServer` expose a bounded, explicit Local5/read_committed, offset-zero retained physical Kafka page (key/Event ID/raw value SHA-256, partition/offset/source input provenance), refusing gaps, malformed/missing bytes, retention truncation or wrong metadata. `KubernetesUnifiedSourceCompletenessOracle` independently freezes all five Kafka ends and PG generation/checkpoints, waits bounded catch-up, checks every physical Kafka event against paged PG Inbox and independently recomputes the durable prefix, rejects extras and end/generation drift, and writes source evidence from a **separate third run-owned observer Pod**. Verifier true Embedded Kafka integration, 15 Oracle negative/positive tests and Kubernetes module `check`/`manifestTest` EXIT0. Deployed execution is still **UNVERIFIED** |
| Latest source-aligned Java and Local manifest quality | `:tools:risk-matching-e2e-verifier:check`, `:services:market-data-projection:check`, `:services:query-service:check`, `:tools:kubernetes-tests:check`, `:tools:kubernetes-tests:manifestTest`, and repository `staticAnalysis` were run in one `--no-daemon --max-workers=1` Gradle invocation, Kafka NMT option exported: **BUILD SUCCESSFUL, 133 actionable tasks, 7 executed, 126 up-to-date**. Retained log: `out/verification/market-data-unified-270-reconciliation-20261129-r1/final-scoped-aggregate.log`. This is source-level regression/quality evidence, not a disposable business Live PASS |
| Bounded observer Pod phases RED→GREEN | `KubernetesMatchingEventsTest` first failed compilation on missing generation, UID and deadline seams. The focused #270 optional and critical phases now use distinct run-owned observer Pods with separate 600s `activeDeadlineSeconds` values. UID/resourceVersion preconditions guard deletion, and every operation requires the original UID, Ready state and sufficient remaining Pod lifetime. Negative tests reject replaced/unowned/failed/near-expiry Pods; scoped Kubernetes tests and static analysis pass. No deployed phase transition PASS is claimed |
| Final focused P2 component verification | `./gradlew --max-workers=2 :tools:risk-matching-e2e-verifier:check :tools:kubernetes-tests:check :tools:kubernetes-tests:manifestTest --offline --console=plain` EXIT 0, 42 tasks (15 executed). Kafka observer negative controls 7/7 and Kubernetes observer identity/lifetime controls 4/4 PASS; Checkstyle, PMD and SpotBugs PASS with observer helper source included in the analysis scope. `:services:query-service:test` EXIT 0 when run separately with `--max-workers=1`; an earlier overlapping aggregate had Gradle worker `EOFException`/test result transport errors and was not counted as PASS |
| r14 source fingerprint result | `out/verification/market-data-unified-270-focused-20261129-r14/summary.json`: `assertions=FAIL` solely with `verification source changed during the run`; `diagnostics=PASS`, `cleanup=PASS`. This source guard result is not a business outcome and cannot certify the later code changes |
| r15 current-source build interruption | `/tmp/simplematch-270-live-focused-r15.log` and `out/kubernetes-build/market-data-unified-270-focused-20261129-r15/inputs.json` show build receipt `BUILDING` and last output at Flyway Runner image export. No original `summary.json`, no subsequent Gradle exit/result and no kind cluster were found. **UNVERIFIED_INTERRUPTED before business checks**; do not infer an image, resource, or trading failure. Snapshots retained under `out/verification/market-data-unified-270-p2-20261129-r1/` |
| r9 recovered exact cleanup | `out/verification/market-data-unified-270-focused-20261129-r9-orphan-cleanup/{preflight,postflight}.json`: saved run UUID, Docker daemon and 4/4 exited node IDs matched, single named kind cluster deletion Exit0, no node/volume remnants; original r9 summary **MISSING** and business **UNVERIFIED_INTERRUPTED** |
| r10 pre-kind stop and environment block | `out/kubernetes-build/market-data-unified-270-focused-20261129-r10/inputs.json` remains BUILDING; r10 deliberately interrupted before cluster creation when `/tmp/simplematch-kubernetes-coordination` was found root-owned (mode 0755) after host reset; no Live result. Scoped administrator ACL action is pending; do not treat as a failed business case |
| `bash scripts/test-local-image-rendering.sh` and `bash scripts/test-local-image-transport.sh` | Both exit 0 after excluding retired Streamer from Local active image listing |
| `kubectl kustomize --load-restrictor LoadRestrictionsNone deploy/k8s/overlays/{local,staging,production}` (each separately) | Exit 0; 78/90/90 resources; render-only, no apply |

No canonical cluster/registry, historical CDC certification, full Gate 4 stress,
Gate 5 public FIX four-phase run, or Gate 6 clean-source `verifyAll` is claimed.

Independent P2 disposition: the raw Kafka observer now verifies the physical
record key against the Event ID bytes and retains the exact observed key as
`recordKeyHex`. The focused optional/critical scenario also replaces the
observer between phases and checks the run owner, original Pod UID, readiness,
and remaining operation time without increasing the 600s Pod deadline. Both
changes have focused regression tests and scoped static analysis. Actual
disposable Pod lifecycle behavior still requires a completed source-bound Live run;
r14 failed the source fingerprint and r15 stopped during image build, so
neither run establishes a new business PASS. The separate five-partition
retained-history re-scan is still not calibrated for 30-day retention and
startupProbe; that operational risk remains open until measured.

## Latest acceptance-oracle quality changes (2026-11-29)

These checks do not constitute a deployed Live PASS. The source-bound r16, r18,
and r19 attempts stopped during image building before Kind creation. Their
`BUILDING` receipts remain evidence of interruption, not business success or
business failure. No canonical cluster, registry, or persistent data was used.

* **Independent initial boundary:** The Local5 Kafka observer now reads the five
  physical `matching.commands` offset-zero Open Barrier records, with UUID
  record key, protobuf header, matching image identity, schema/topology and
  cross-owner session/artifact/routing agreement. A separate Kubernetes oracle
  compares the evidence with the approved trading day, artifact checksum and
  routing version. Missing, reordered, duplicated, truncated, or conflicting
  records fail closed. This is distinct from terminal Close Barrier evidence.
* **Physical event/PG reconciliation:** The complete five-partition audit now
  also emits an independent SHA-256 provenance fingerprint that includes every
  source input offset as eight big-endian bytes. The physical Kafka event,
  PostgreSQL Inbox and durable checkpoint must still agree at every position.
  A focused negative test proves identical Event IDs/payloads cannot conceal
  changed input provenance. No new database schema or durable hash was added.
* **Public critical fault:** The old `completion.isDone()` assertion was not an
  independent FIX-delivery observation because a test-owned recovery Future
  blocked completion. It was removed. With Persistence down, the fixture now
  sends a second actual FIX NewOrderSingle in the original client session and
  requires a correlated rejection, zero Risk admission and unchanged Kafka
  command ends. It does **not** incorrectly require independent FIX delivery
  to stop while Persistence is absent.
* **Recovered readiness and diagnostics:** After recovery, readiness must
  converge to `OPEN_ELIGIBLE`, while Gateway remains operator-paused; an
  automatic OPEN fails the focused oracle. On a failed Kafka observer command,
  the test attempts bounded collection of verdict and command diagnostics
  without overwriting Event evidence or changing the original failure.

Source-only verification: `InitialOpenBarrierVerifierTest` exercised real
Embedded Kafka and physical truncation negatives (7/7 PASS); verifier module
`:check` passed with Checkstyle, PMD, SpotBugs and 61 tests
(`/tmp/worker9-initial-barrier-check3.log`). Kubernetes initial-barrier
approved-source tests passed 5/5
(`/tmp/simplematch-270-initial-openbarrier-acceptance-focused-r2.log`), and
independent manifest checks passed
(`/tmp/simplematch-270-initial-openbarrier-manifest-alone-r4.log`). Full
post-change source-scoped quality, independent final reviews, and an owned
disposable Live business run are separate requirements. Overlapping Gradle
invocations twice corrupted shared JUnit binary results with `EOFException`
or `NoSuchFileException`; neither infrastructure failure is a business verdict.

Operational limitation: the retained-history verifier is not calibrated for
30-day Kafka/PG history versus rebalance, startupProbe or the bounded helper
Pod lifetime. PostgreSQL Inbox is append-only in normal writes and a controlled
rebuild rotates generations; arbitrary external SQL mutation during an audit
is not a certified threat model. A second unfenced full scan would add large
O(history) overhead without proving a single atomic database snapshot.

## 2026-11-29 resumed #270 acceptance-quality verification

This section supersedes older claims of latest-source acceptance without altering
historical run results. The five-partition initial Open Barrier Kubernetes oracle
now rejects duplicate canonical command IDs even when each record key matches
its duplicate ID. The adversarial test first failed against the old oracle
(six tests, one expected failure) and then passed after the unique-ID guard.
The focused RED and GREEN logs are preserved in
`out/verification/market-data-unified-270-resume-20261129/`.

After that fix, the scoped verifier, Projection, Query, Kubernetes `check`,
`manifestTest`, and repository `staticAnalysis` aggregate passed with 133
tasks (60 executed, 73 up-to-date), using NMT in `KAFKA_OPTS` and one Gradle
worker. The retained log is `scoped-aggregate-r22.log`. The earlier r21 did
not pass because an independently edited Market Data Streamer error message
exceeded the Checkstyle line limit; a line-wrap correction preserved its
behavior and the complete aggregate then passed. Independent final Standards
and UMD-01..UMD-10 Spec reviews found no confirmed P0/P1/P2 in the final
acceptance-oracle delta. This is **not** deployed business acceptance.

Two subsequent disposable focused builds, r23 and r24, stopped at the official
`kubernetesBuildInputs` source-fingerprint guard before Kind. The r23 preflight
fingerprint was
`c487b32486f8c6816db223f92891cf53c6437f39fbc68f965d68da166f9adab8`;
`matching-engine/tests/matching_kafka_fixture_publisher.cpp` was modified
during the build. The r24 preflight fingerprint was
`24b5328df29f8eb8bf2258443eedef5f8aa32bfc8d0302e75138390996e94e5d`;
Unified rebuild quiescence and the verifier source-page reader were modified
during its build. Both failed closed on source drift, with logs and BUILDING
receipts retained. Neither produced Kubernetes business assertions or Live
PASS. The 16 run-specific images for each invalidated attempt were separately
inventoried, verified unreferenced by containers and Kind, and retired by
exact tag. No shared image, registry, volume, cache, canonical cluster, or
persistent state was removed.

The evidence directory includes source SHA-256 and evidence SHA-256 manifests.
These hashes document observations only, not a stable full-source freeze.
UMD-01 deployed exact history, UMD-08 public FIX critical fault/recovery,
and Issue #270 acceptance remain **UNVERIFIED** until a source-bound disposable
Live run completes with owner/UID, receipt, and cleanup proof.

## Source-bound disposable r25 live result and corrective work

Unlike r23 and r24, r25 completed the source-bound build receipt, imported
run-owned images, created disposable Local5 Kind
`simplematch-s3-6b3e25f4-f84`, and reached the public critical fault phase.
The original run UUID was `6b3e25f4-f847-4dc5-bfbf-d8dda0ee9bde`.
The run produced a genuine, externally observed FIX NewOrderSingle rejection
with `ExecType=8`, `OrdStatus=8`, and `NEW_ORDERS_PAUSED`, but its acceptance
assertion incorrectly compared the rejected seller-account FIX `Account` to
the resting buyer account. The original FIX receipt and rejected FIX receipt
both reported the same seller account; the expected UUID differed. The
independent assertion failed; **r25 is FAIL, not PASS**. The test now uses the
explicit `criticalAccount` for both the rejection and Risk admission query.
Its original `summary.json` records `assertions=FAIL`, `diagnostics=PASS`,
`cleanup=PASS`. The owned Kind cluster was removed and independently checked
absent. Original run artifacts are retained under
`out/verification/market-data-unified-270-focused-20261129-r25/`.

The subsequent Kubernetes offline `check` first found a distinct Hard Reset
safety fixture expecting a retired PV cleanup message, then a retry encountered
the shared Gradle test-results binary race (`NoSuchFileException`). Neither
result is a source-aligned final quality PASS. Re-run all affected checks
without overlapping Gradle tasks before trying another clean source-bound
disposable Live. Source-bound UMD-01 Kafka↔PG verification and full critical
recovery were **not reached** in r25 and remain unverified.

## Initial source findings

- The current `MarketDataProjectionProgressStore.assertContiguous` accepts an
  arbitrary first offset when the PG progress row is missing; this cannot
  certify the successor's initial-boundary requirement.
- The existing `MarketDataProjectionConsumer` acknowledges after
  `NonCriticalDeliveryController` retry scheduling or dead-letter handoff,
  even without committed Book/progress. The **successor Local ingress** must
  instead fail closed and keep the record unacknowledged.
- `MarketDataProjectionWriter` currently persists an outbox publication
  intent and Redis-repair metadata; the successor Local transaction must
  own **latest complete snapshot, generation and contiguous source progress**
  without a secondary Kafka publication dependency.
- The existing Streamer gRPC broadcaster already has per-subscriber bounded
  queues and register-before-bootstrap handling. Reuse and verify these
  observable properties rather than creating a second unbounded fan-out.
- `deploy/k8s/overlays/local` and the shared base still render legacy
  Projection/Streamer, Market Data Connect, Outbox CDC, Redis and app PDBs.
  Modify Local rendering without deleting Standard-profile shared resources.

## Worktree protection and evidence semantics

At start: local HEAD `2e76db1f`, remote accepted Local contract
`8068a7f79a535a0929ece15d1c06ce0f968a3f85`, approximately **224**
preexisting dirty/untracked paths, zero new branch/worktree. Existing
modified source and manifest paths are **pre-existing WIP**, not permission
to overwrite. No canonical cluster/registry, secrets or legacy CDC
certification scripts. This matrix is a traceability aid, not a
PASS or implementation authorization for #267–#269.
