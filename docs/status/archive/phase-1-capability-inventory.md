# Phase 1 Trading Release Remaining-Work Inventory

This is the retained implementation-status inventory for the Phase 1 Trading Release:
the daily Market Reference Artifact, Risk-to-Matching routing, deterministic Matching, downstream
durability, required read paths, deployment/security, certification, and pre-release cleanup. The
canonical release-scope definition lives in
[`system-boundaries.md`](../../../services/docs/architecture/system-boundaries.md#phase-1-trading-release-boundary).
This inventory records the original Phase 1 acceptance boundary. It is not a live status
report for the later single-topology and PostgreSQL decisions. Use the owning
[GitHub Issues](https://github.com/WenHsuanYu/SimpleMatch/issues) for active work.
Use [ADR-0018](../../adr/0018-single-five-owner-topology-and-unified-market-data.md)
and [ADR-0019](../../adr/0019-postgresql-bootstrap-role-and-schema-ownership.md)
for the accepted successor design. Neither decision establishes implementation or certification.

Status was reconciled against the current worktree and issue backlog on 2026-09-22. An accepted
Phase 1 capability is not `COMPLETED` until the repository contains its implementation and the
required source-aligned local verification evidence. Later portfolio-focused hardening is tracked
separately and does not reopen an already completed Phase 1 capability. External production certification and live
staging/production promotion are not goals of this project. Their deployment values and run
sequence remain template work with placeholders and are neither current completion criteria nor
blockers. Aggregate issue [#10](https://github.com/WenHsuanYu/SimpleMatch/issues/10) and cleanup
issue [#119](https://github.com/WenHsuanYu/SimpleMatch/issues/119) were closed as `completed` on
2026-09-04 after the required Phase 1 child issues were completed and the fresh #119 gate passed.

The historical Query evidence was recorded against the certified pre-squash tree in
`out/certification/issue-137-query-20260902-start-offset-query2/provenance.json`; the integrated
deployment evidence recorded in that 2026-09-04 release snapshot was source-aligned to
`0d5f1737691dda104b5f5d878e0d61f644d0772a` in
`out/certification/issue-138-20260904-post-squash/evidence-manifest.json`. A fresh source-aligned
production-like run for the #119 cleanup was retained on 2026-09-04 at source revision
`93815beb11a8569bae5bcb10235a9d865ea9a27a`; its evidence and boundaries are recorded below. The
subsequent three-commit history-only squash preserved the exact validated runtime tree and was
pushed to `origin/master`. Retained evidence is therefore tree-aligned, while the existing
exact-commit-ID provenance helper remains a non-blocking workflow follow-up for future dependent
certifications.

Certification tooling changed on 2026-10-28.
Current runs execute selected phases in a new evidence directory and retain schema version 2 results.
Historical PASS reuse, same-run resume, output lineage, and reuse measurement retired together.
This tooling change does not establish a new deployed certification result.
See the [retired execution contract](../../verification/archive/local-certification-phase-dag.md) for historical provenance and [current runbook](../../verification/local-production-like-certification.md) for executable verification.

Database-test source changed under [#202](https://github.com/WenHsuanYu/SimpleMatch/issues/202) on 2026-11-02.
Active H2 fixtures and runtime compatibility are removed. H2 results quoted below remain historical evidence.
The [cutover record](../../plans/archive/h2-removal.md) records the completed P2 PostgreSQL/component suites (1,083 cases) and seven-case local FIX certification rerun;
the old H2 results do not prove the new PostgreSQL paths.

## Status vocabulary

| Status | Meaning |
| --- | --- |
| `COMPLETED` | The required behavior and its source-aligned local production-like gate have passed; later non-certifying hardening is called out explicitly in the evidence. |
| `PARTIAL` | Required local implementation, deployment resources, or the local production-like gate is incomplete. |
| `NOT_STARTED` | No repository implementation of the target capability exists. |
| `OBSOLETE_TO_REMOVE` | Current code implements a superseded design and must be removed or migrated. |
| `NON_BLOCKING` | A bounded follow-up with independent engineering value; it does not reopen or block the completed Phase 1 release boundary. |

## Verification boundary

The historical Phase 1 completion target was the repository-owned local production-like gate.
That gate tested the then-current three-broker Kafka profile, 15 Matching owners, PostgreSQL,
Redis, Debezium/Kafka Connect, Kubernetes ownership, and end-to-end recovery.
These retained results do not certify the accepted five-owner Unified Market Data target.
The current Local acceptance procedure is
[verifyAll](../../verification/local-production-like-certification.md#complete-local-verification).
Local verification is not evidence of Staging or Production deployment.

`deploy/k8s/overlays/local` is executable local configuration. The `staging` and `production`
overlays are deliberately separate templates: their registry names, image digests, external
endpoints, CIDRs, and credentials remain placeholders until a later promotion. Those placeholders
are prepared for a later promotion only; they do not keep a locally verified capability in `PARTIAL`
and must not be interpreted as a requirement to push images or obtain external credentials now.

## Interpreting `PARTIAL`

| Class | Current entries | Meaning |
| --- | --- | --- |
| Compatibility or legacy cleanup | None | The #119 source/configuration cutover and its fresh source-aligned local production-like gate are complete. |

## Non-blocking hardening and efficiency improvements

The following items were identified during certification review and are now implemented as
post-certification hardening. They must not replace the fresh, service-scoped Flyway Job, weaken the
proof that every certification run applies migrations against its own database state, or be used to
reuse a runtime namespace whose source or image identity changed.

| Improvement | Current implementation | Boundary |
| --- | --- | --- |
| Prepare offline dependencies for one-shot migration Pods | The Flyway image prepares the pinned wrapper and all six registered owners' migration dependency closures at build time, packages an immutable seed, and creates a fresh writable home/workspace for each invocation. Runtime migrations use `--offline` (`49b1d8d`, `5f20a2f`). The verifier retains its locked BuildKit Gradle cache. | This avoids runtime Maven access without sharing mutable runtime state. Every new certification still executes its own service-scoped migrations and verifies completion/error evidence. The current local certification record links the full deployed migration result, including six successful service-scoped Jobs. |
| Absorb a transient Matching Kafka coordinator race | The direct Kafka consumer retries only `RD_KAFKA_RESP_ERR_NOT_COORDINATOR`, for at most five attempts with `100/200/400/800 ms` backoff (`b2af17c`). | Non-retryable errors and exhausted retries remain fatal; no unknown recovery boundary is accepted and no certification phase is skipped. |
| Preserve evidence across a history-only squash | The pre-squash certification evidence is retained after verifying that the squash produced the exact same runtime tree. | Evidence is not relabeled as exact-HEAD provenance; the existing commit-ID check may require a future refinement before dependent evidence is reused. |

## Current local verification baseline (2026-10-20)

This baseline follows the agreed development-environment and throughput scope. The current
record includes fresh native single-CPU calibration and deployed Kafka/Matching small-batch
measurements, with the existing integrity and recovery gates. These are measured rates for
the documented workload, not a fixed minimum-TPS guarantee or full FIX-path saturation test.

The [current local certification record](../../verification/archive/current-local-certification.md) identifies
source `239e7b9b592e66669acd0f5332fa5cf4bdbc2fdc` and aggregate run
`20261020-033756-224519`. The unskipped full aggregate exited 0 with 62/62 required phases passing;
its plan, results and manifest agree, and an independent retained-file audit passed. The same
record lists the separately accepted public-interface and recovery verdicts, environment events,
resource limits and cleanup. Those scenario results must be read separately from the aggregate.

Use that record for the current verification baseline. Earlier #119, r13 and r14 entries below
retain their original source and claim boundaries; they are historical evidence. The new run does
not reconstruct missing files, change the accepted Phase 1 scope or certify external production.

## Evidence availability audit (2026-10-18)

The [historical certification evidence audit](../../verification/archive/local-certification-evidence-audit.md)
separates directly available records from historical references and unconfirmed aggregate results
as of 2026-10-18. Its r13/r14 findings are superseded as the current baseline by the new record
above; their historical classifications remain unchanged.
The r13 run at `out/certification/issues-158-159-20260917-r13/` has a report, manifest and 61 matching
PASS phase results at source `c7147e0aa232744250828be0c4cfdb5973dd1cc6`. It is the complete historical
aggregate record directly inspected in this audit, not a certification of the current runtime.

The r14 run retains source `cf4e8f234c5aeeb271df60f07b89a6f25ca0e36d` in its phase results and logs,
but only nine completed results and no aggregate manifest. Its original report says `PASSED`;
aggregate completion cannot be confirmed. The #137 Query provenance/verdict and #138 manifest
cited below are absent from this workspace on the audit date. Their historical claims remain
recorded, while the #119 report and manifest are still available. These availability findings do
not change accepted Phase 1 capability status or upgrade focused evidence to an aggregate PASS.

## Historical release verification evidence (2026-09-04)

- The retained Query production-like run passed with status `PASSED` in namespace
  `simplematch-local-cert-20260901-180937-1202218`; its companion Query verdict is `PASS` with 9/9
  checks, including deterministic rebuild, PostgreSQL fallback, freshness restoration, Redis
  rebuild, active-processing liveness, and critical-path isolation. Reports are
  `out/certification/issue-137-query-20260902-start-offset-prod2/report.md` and
  `out/certification/issue-137-query-20260902-start-offset-query2/verdict.json`. The retained Query
  provenance records source revision `b6fa6d21854a8be3088a07459379f7f26336dd54`, the certified
  pre-squash tree.
- The integrated cross-service run recorded in this release snapshot passed all 62/62 phases in
  namespace
  `simplematch-local-cert-20260903-173801-1848616`. It includes the three retained CDC connectors,
  Flyway Jobs, Kubernetes workload/fleet checks, the CDC pause/recovery observation, zero-traffic
  freshness, sensitive-log checks, and retained-run provenance. Evidence is under
  `out/certification/issue-138-20260904-post-squash/`; its manifest records source revision
  `0d5f1737691dda104b5f5d878e0d61f644d0772a`.
- The fresh #119 source-aligned production-like run passed all 59/59 phases in namespace
  `simplematch-local-cert-20260904-114743-479272`, using the approved 2026-08-27 Market Reference
  delivery artifact and registry transport. It includes the v2-only runtime/deployment contract,
  six service-scoped Flyway Jobs, Risk and Account outbox connector registration, the CDC
  pause/recovery and zero-traffic freshness observations, the 15-pod Matching fleet, and retained
  run provenance. Evidence is under
  `out/certification/issue-119-20260904-r2/`; its report is `PASSED` and its manifest records source
  revision `93815beb11a8569bae5bcb10235a9d865ea9a27a`.
- The post-certification hardening recorded in this release snapshot passed the focused native
  Matching suite,
  the full 80-test/15-suite native ingress executable, Flyway shell contract/grammar checks, and
  Docker BuildKit Dockerfile checks. The fresh #119 run validates the pre-squash tree whose exact
  runtime contents were preserved by the subsequent history-only squash; the hardening remains
  non-blocking and does not replace the service-scoped migration or retained-provenance gates.

## Verification evidence history (through 2026-08-16)

- Native CTest now passes all 75 tests, including the pinned-writer startup gate, terminal alert,
  ownership fencing, bounded replay, commit watermark, and crash-window checks. The full messaging
  build also passes all 72 tests under ThreadSanitizer without a reported data race.
- A disposable single-node `simplematch-live` kind cluster ran one real `matching-0` process against
  an in-cluster Kafka broker. The process acquired and renewed its partition Lease, mounted a
  `ReadWriteOncePod` PVC, consumed the Open Barrier plus two order commands, reached `READY`,
  committed input offset 3, and published two `matching.events` records.
- A normal Pod restart demonstrated Lease handover from the old Pod UID to a new UID, PVC baseline
  replay, recovery to `READY`, zero Kafka lag, and no additional output events. This is an
  integration smoke only: the cluster had one node, one Kafka broker with replication factor 1,
  local-path storage, and no external production-platform certification. Those platform-specific
  controls are intentionally outside this project's acceptance boundary.
- The canonical three-worker `simplematch-live` local run now has fresh deployed evidence for both a
  normal `matching-0` Pod replacement and an exact Matching container crash. The normal replacement
  kept the same Node/PVC/PV and completed in 28.062 seconds with 3.225 seconds of marker-batch
  replay; the process-crash case kept the same Pod UID/Node/PVC/PV, moved restart count from 2 to 3,
  completed in 33.856 seconds with 3.161 seconds of replay, and both cases observed zero loss and
  zero duplicates. The strengthened deployed collector also passed the 15-pod, 5/5/5 placement,
  per-writer CPU cgroup, native-capacity, and per-event correlation gates. Evidence is under
  `out/certification/local-production-like/e2e-rebuild-20260815-144800/`. These are local
  marker-batch claims, not worker takeover, soak, full-day replay, or external production claims.
- The same canonical three-broker run also deleted only `kafka-0` normally and verified the
  two remaining brokers could complete an 8-command/8-event real data-plane batch with zero loss
  and duplicates while the replacement was not Ready. The replacement received a new Pod UID but
  returned to `simplematch-live-worker2` with the same `kafka-data-kafka-0` PVC and PV; after it
  became Ready, all 15 partitions of both Matching topics reported ISR `0,1,2`, the three KRaft
  voters were present, and maximum follower lag was zero. This proves local single-broker Pod-loss
  and same-PVC rejoin behavior, not worker loss, PVC loss, destructive storage takeover, or a
  full-day replay claim. Evidence is under
  `out/certification/matching-deployed/kafka-broker-replacement-20260815/`.
- A fresh canonical three-worker worker-stop run stopped
  `simplematch-live-worker2`, observed the Node become NotReady, restarted the same Docker
  container, and recovered `matching-0` on the same Pod UID, Node, PVC, and PV. Replacement took
  76.956 seconds and replay catch-up took 3.542 seconds; the run observed zero loss and zero
  duplicates. The deployed collector passed 15/15 readiness, 5/5/5 placement, all 15 writer
  CPU-allowance checks, native capacity, and the worker-stop E2E evidence. Evidence is under
  `out/certification/local-production-like/worker-stop-prep-20260816-r3/`. This proves only
  temporary same-worker recovery; it does not prove PVC loss, cross-node takeover, or external
  HA.
- The native local-day replay test processed the bounded 10,000-command envelope in bounded
  batches, and the repeated native profile passed 10 cycles / 102,000 commands and events with
  deterministic state and serialized-event checksums, zero loss, and zero duplicates. Evidence is
  under `out/certification/matching-local-depth/final-20260815/`. This is the side-project's
  bounded local-day and soak profile, not a 24-hour wall-clock endurance run.
  S5 later retired the separate ten-cycle loop. Its historical measurements remain unchanged.
  Current basic native verification uses the [existing CTest suite through Gradle](../../verification/native-verification.md).
- The Docker data move was corrected before the fresh 2026-08-15 run: Docker now uses a
  Linux-backed root, the repository preflight verified `simplematch-live` as one control-plane plus
  three labelled workers, and the canonical Kubernetes workload run completed. The earlier NTFS
  overlay failure is historical; the kind creation guard and
  [operation manual](../../operations/operation-manual.zh-TW.md) now own filesystem prevention.
- Gateway Kubernetes resources were applied and inspected at API level: one replica, digest-pinned
  image, Bound data PVC, owner-0 Service, and resource-scoped ConfigMap RBAC. The placeholder
  Gateway image is not available, so its Pod remained `ErrImagePull`; no Gateway runtime or
  end-to-end admission claim follows from this check.
- The current implementation pass adds a bounded `marketdata-streamer` Kafka-to-gRPC runtime,
  authenticated Gateway operations over HTTP, a production Debezium Connect deployment template,
  projection replay reset operations, and a measured-versus-replay checksum in the native capacity
  benchmark. Focused service tests, the Matching benchmark smoke, connector contract checks,
  Kubernetes overlay validation, the complete Gradle test suite, global static analysis, and the
  native CMake/Ninja test suite pass.

- On 2026-08-12, the complete repository-owned local production-like gate passed with local
  `bootBuildImage`/Dockerfile images, the production-shaped Compose dependency graph, all seven
  Kubernetes Flyway Jobs, the Java/Matching workload fleet, and the Matching fleet verification.
  It used the explicitly approved `2026-08-11` Market Reference delivery fixture because a current
  `2026-08-12` fixture is not present; the report records that trading day. The gate's generated
  Compose project and Kubernetes namespace were removed after the run, including test PVCs/PVs.

- The certification runbook now separates the repository-owned local production-like gate from the
  later staging/production template sequence. The external sequence remains available as a
  promotion template, but it is not part of this project's acceptance target or a completion
  blocker.
- The Kafka profile validator now accepts an external TLS/SASL command-properties file and rejects
  duplicate replica broker identities. These changes strengthen the repository gate; they do not
  claim certification of an externally operated production environment.
- The Matching Kafka profile tests now fail closed for partition-level and topic-wide replica/ISR
  drift, leader loss, unsafe broker policy, unsafe producer settings, insufficient 30-day capacity,
  and the one-broker local profile. The local certification runner passes producer and capacity
  evidence into the same validator.
- The Account v2 source/configuration cutover guard and the repository-local
  `AccountReservationSagaRecoveryIntegrationTest` pass. The test uses real Account v2 gRPC and
  independent H2 transactions to prove remote success followed by Risk failure recovers the same
  reservation without a second Account mutation. S5 later retired the completed source guard.
  Its earlier result remains historical evidence. The [S5 disposition](../../plans/archive/shell-test-reduction-s5.md)
  records current test owners and the intentional loss of source-pattern enforcement.
- The first same-day gate attempt failed closed at `kubernetes-inputs` because the default current
  day had no approved delivery manifest. That was an input-fixture blocker, not a Kubernetes
  workload failure; rerunning with the repository's approved historical fixture passed. No external
  Kubernetes context, broker credentials, PostgreSQL endpoint, or external FIX session is required
  for this local milestone.

## Frozen target boundaries

- The Phase 1 Trading Release is the first complete pre-release trading-system boundary. It is not
  the same concept as a numbered refactor phase.
- Market Reference is an offline builder, not a runtime service. It produces one immutable
  `market_reference.json` for each Asia/Taipei trading day.
- The artifact covers every Phase 1 eligible XTAI and ROCO regular-board common stock. It contains
  metadata, reusable market rules, instrument facts, eligibility, and complete stable routing
  assignments.
- Risk and all 15 Matching pods load the same artifact at startup. There is no Market Reference
  runtime topic, outbox, projection, or synchronous lookup.
- `matching.commands` and `matching.events` each have 15 fixed partitions. `matching-N` owns
  partition `N`, and each partition owns at most 150 instrument order books.
- Kafka `matching.commands` is the authoritative durable ordered input journal. A separate local
  per-command fsync journal on a file or PVC is not part of the target architecture; the small PVC
  baseline is only a recovery-coordinate acceleration index and Kafka remains authoritative.
- Each native Matching process uses a Kafka ingress thread, a preallocated input ring, one
  single-writer Matching core, a preallocated output ring, and a Kafka publisher/coordinator.
- PostgreSQL is the permanent trade and projection store, but it is not used to recover Matching
  order books.
- The required Query capability owns rebuildable PostgreSQL and Redis projections and never reads a
  different service's database. Query failure degrades reads but cannot pause the trading path.
- Risk and Account now use one final typed v2 reservation RPC; Account v1 transport is removed.
- One QuickFIX Gateway owns Phase 1 FIX sessions. It starts `PRE_OPEN`; admission opens only after
  the accepted readiness checks pass.
- Every Phase 1 workload passes the accepted local production-like overlay, Secret,
  transport-security, migration-job, connector, network-policy, readiness, telemetry, and
  deployment gates. Staging/production apply and environment-owned enforcement remain promotion
  templates rather than this project's certification target.
- Kafka delivery is at least once. Deterministic identities plus consumer-owned inboxes make local
  business effects idempotent.

## Summary

| Capability | Current status | Primary tracker |
| --- | --- | --- |
| Offline official-source acquisition and normalization | `COMPLETED` | [#121](https://github.com/WenHsuanYu/SimpleMatch/issues/121) |
| Candidate/final artifact workflow and approval evidence | `COMPLETED` | [#124](https://github.com/WenHsuanYu/SimpleMatch/issues/124) |
| Canonical artifact schema, identity, and packaging | `COMPLETED` | [#122](https://github.com/WenHsuanYu/SimpleMatch/issues/122) |
| Stable 15-partition routing assignment | `COMPLETED` | [#123](https://github.com/WenHsuanYu/SimpleMatch/issues/123) |
| Runtime Market Reference publication stack (retired) | `COMPLETED` | [#119](https://github.com/WenHsuanYu/SimpleMatch/issues/119) |
| Risk artifact loading and `matching.commands` publication | `COMPLETED` | [#126](https://github.com/WenHsuanYu/SimpleMatch/issues/126) |
| Native deterministic Matching runtime | `COMPLETED` | [#127](https://github.com/WenHsuanYu/SimpleMatch/issues/127) |
| Kafka journal recovery and trading-day barriers | `COMPLETED` | [#128](https://github.com/WenHsuanYu/SimpleMatch/issues/128) |
| `matching.events` wire identity and publication | `COMPLETED` | [#129](https://github.com/WenHsuanYu/SimpleMatch/issues/129) |
| Permanent PostgreSQL trades and fills | `COMPLETED` | [#130](https://github.com/WenHsuanYu/SimpleMatch/issues/130) |
| Account critical Matching-event consumption | `COMPLETED` | [#131](https://github.com/WenHsuanYu/SimpleMatch/issues/131) |
| Final Account reservation v2 RPC | `COMPLETED` | [#139](https://github.com/WenHsuanYu/SimpleMatch/issues/139) |
| Account DataSource Boot auto-configuration | `COMPLETED` | [#140](https://github.com/WenHsuanYu/SimpleMatch/issues/140) |
| Durable QuickFIX execution delivery | `COMPLETED` | [#132](https://github.com/WenHsuanYu/SimpleMatch/issues/132) |
| Runtime market-data projection | `COMPLETED` | [#133](https://github.com/WenHsuanYu/SimpleMatch/issues/133) |
| Required query service and Redis read models | `COMPLETED` | [#137](https://github.com/WenHsuanYu/SimpleMatch/issues/137) |
| Gateway operational admission control | `COMPLETED` | [#135](https://github.com/WenHsuanYu/SimpleMatch/issues/135) |
| Matching StatefulSet ownership and fencing | `COMPLETED` | [#134](https://github.com/WenHsuanYu/SimpleMatch/issues/134) |
| Cross-service deployment, security, and observability | `COMPLETED` | [#138](https://github.com/WenHsuanYu/SimpleMatch/issues/138) |
| Production-shaped Kafka topic profile | `COMPLETED` | [#125](https://github.com/WenHsuanYu/SimpleMatch/issues/125) |
| Performance and recovery certification | `COMPLETED` | [#136](https://github.com/WenHsuanYu/SimpleMatch/issues/136) |
| Pre-release compatibility and legacy cleanup | `COMPLETED` | [#119](https://github.com/WenHsuanYu/SimpleMatch/issues/119) (with completed [#120](https://github.com/WenHsuanYu/SimpleMatch/issues/120)) |
| Representative multi-node resilience milestone | `COMPLETED` | [#151](https://github.com/WenHsuanYu/SimpleMatch/issues/151) |
| Portfolio-focused admission/deployability/integration/recovery follow-ups | `NON_BLOCKING` | [#160](https://github.com/WenHsuanYu/SimpleMatch/issues/160), [#161](https://github.com/WenHsuanYu/SimpleMatch/issues/161), [#162](https://github.com/WenHsuanYu/SimpleMatch/issues/162), [#164](https://github.com/WenHsuanYu/SimpleMatch/issues/164), [#168](https://github.com/WenHsuanYu/SimpleMatch/issues/168), [#179](https://github.com/WenHsuanYu/SimpleMatch/issues/179) |

### Local resilience capability evidence #154 through #159

The local PostgreSQL/Redis and Kafka KRaft manifests are implemented and their static/fake
lifecycle contracts pass. The focused seam is
`scripts/run-local-resilience-dependencies.sh`; it accepts only an existing disposable namespace
with an explicitly matching run-id, confirms a stable control plane before fault injection, captures
exact runtime identity, and writes diagnostic-only evidence without rerunning the complete
production-like runner. PostgreSQL evidence requires the original slot-0 Pod, RWO PVC/PV, and a
durable row in Flyway-owned `risk_service.local_resilience_marker` after worker return; the row is
removed after observation so repeated diagnostics do not accumulate state. Worker-stop also records
that no PostgreSQL replacement Pod was assigned to another worker before return, and it must not write
observer-owned `risk_service.cdc_delivery_lag`. Kafka evidence requires all three fixed ordinal identities,
RF3 marker data, two available brokers during one worker fault, and ISR3 after rejoin. Redis worker-stop
evidence requires a new Ready Pod on a different worker and records that `emptyDir` cache state is
disposable. Its manifest covers both the custom portable-workload taint and the node-controller
`not-ready`/`unreachable` taints with explicit 30-second tolerations; the focused diagnostic waits up
to 150 seconds for the replacement.

Child closure is scoped to the capability owned by the child issue. A child may be marked
`COMPLETED` when its own implementation, contract checks, and appropriately scoped runtime
evidence satisfy its acceptance criteria. Issue #151 was narrowed and closed on 2026-09-21 as a
representative multi-node resilience milestone; it no longer requires every fault family to be
re-executed under one aggregate runner or verdict. Focused evidence remains valid only for the
claim it actually proves and must not be relabeled as production HA, external certification, or a
broader business-recovery result.

| Issue | Current status | Remaining completion gate |
| --- | --- | --- |
| [#154](https://github.com/WenHsuanYu/SimpleMatch/issues/154) PostgreSQL and Redis in Kubernetes | `COMPLETED` | PostgreSQL worker-loss and Pod-restart evidence preserves the node-local durable-state boundary; Redis worker-loss evidence demonstrates disposable-cache rescheduling. Evidence remains under `out/resilience/dependencies-154-155-20260905-r2/` and `out/resilience/dependencies-154-155-20260905-r4/postgresql-pod-restart/postgresql.json`. |
| [#155](https://github.com/WenHsuanYu/SimpleMatch/issues/155) Durable Kafka KRaft cluster | `COMPLETED` | Kafka worker-loss and Pod-restart evidence proves the bounded RF3/minISR2 data-plane and same-broker/PVC rejoin behavior used by the local lab. Evidence remains at `out/resilience/dependencies-154-155-20260905-r2/kafka-fixed-r1/kafka.json` and `out/resilience/dependencies-154-155-20260905-r4/kafka-pod-restart/kafka.json`. |
| [#156](https://github.com/WenHsuanYu/SimpleMatch/issues/156) Debezium task reassignment across Connect workers | `COMPLETED` (historical) | The source-aligned focused report `out/resilience/connect-worker-loss-20260906-r12/connect-worker-loss.json` proves exact target identity, task-id-preserving reassignment to a different worker/Pod, and traceable CDC publication after reassignment at its original source. Issue #202 subsequently retired that dedicated runner/verifier. The historical claim is Connect/CDC-specific and is not current Kubernetes HA evidence or a new S5 acceptance test. |
| [#157](https://github.com/WenHsuanYu/SimpleMatch/issues/157) Replicated Java placement contract | `COMPLETED` | The five Java workloads share the rendered two-replica worker-placement contract. The representative query-service observer verifies deployed placement, health/serving boundaries, Pod identity and restart counts, including a bounded Redis outage without a liveness restart loop. It does **not** claim that a Java Pod replacement scenario was executed; #163 was closed `not planned` rather than relabeling this evidence. |
| [#158](https://github.com/WenHsuanYu/SimpleMatch/issues/158) Matching owner placement and fencing | `COMPLETED` | The local contract and retained runtime evidence cover all fifteen ordinal owners, 5/5/5 placement, Lease/PVC ownership, replay-before-Ready behavior, normal replacement, and bounded same-worker recovery. The evidence does not claim PVC loss or cross-node storage takeover. |
| [#159](https://github.com/WenHsuanYu/SimpleMatch/issues/159) Gateway and streamer ownership | `COMPLETED` | The local overlay establishes one node-local QuickFIX owner with an owner-specific Service and one portable `Recreate` market-data streamer. Static ownership constraints are complete. Deployed QuickFIX protocol/session recovery remains the independent follow-up #164; streamer worker-loss certification was intentionally dropped with #167 rather than treated as completed evidence. |

The image-cache precondition is deliberately owned by `scripts/lib/local-resilience.sh`; `scripts/lib/local-kind.sh` remains the generic kind lifecycle helper. This boundary keeps the diagnostic adapter in the CDC verifier scope, so verifier-only changes can reuse a retained runtime without weakening the node-level execution check.

The worker-loss diagnostic now composes two narrow preconditions instead of mirroring the whole
deployment specification. The shared focused preflight validates retained source/runtime ownership;
the image-cache adapter validates only the deployed Connect image identity and executable cache on
eligible nodes. Its evidence is linked from the schema-versioned report, while the recovery clock is
started immediately before the UID-guarded Pod deletion. The fixture test uses a synthetic digest so
it remains deterministic; the real runner records node-observed identities. This keeps tool-level
guarantees in their adapters and leaves application behavior (reassignment and CDC publication) to
the focused runtime gate. The image-cache check is therefore a deployment precondition supporting
#156's startup and recovery boundary; it is not an additional acceptance checkbox and cannot
substitute for the required reassignment or CDC evidence.

These focused reports retain their original claim boundaries and do not imply cross-node storage
takeover, production HA, or external certification. Issue #151 is now closed as a representative
portfolio resilience milestone. The remaining open follow-ups deliberately test independent
engineering properties rather than rebuilding an exhaustive full-local fault matrix.

The 2026-09-05 focused reports are source-aligned to the retained production-like run's namespace
run-id `20260904-175915-1205891`. PostgreSQL preserved the slot-0 Pod, RWO PVC/PV, and Flyway
marker row across both worker-loss and Pod-restart observations; the run-owned marker is removed
after observation. Redis rescheduled to a different worker and lost only its disposable `emptyDir`
marker; Kafka retained the fixed ordinal/PVC/cluster identities, RF3 marker, ISR3, and log-dirs
catch-up across both worker-loss and Pod-restart observations, with its run-owned marker topic
removed after observation. The first Redis attempt is retained as a failed diagnostic because
non-interactive `redis-cli GET` returned an empty line for a missing key; the reviewed classifier
fix belongs to the source and historical run evidence, not the active prevention catalog.
The successful rerun is the report used above. An initial PostgreSQL Pod-restart preflight failure
caused by the caller's global `docker-desktop` context is also retained separately and is not used
as PASS evidence.

## Remaining portfolio-focused follow-ups

The Phase 1 release capabilities above remain complete. The following issues are bounded
follow-ups chosen for distinct engineering value; GitHub owns their current delivery status.
None is a parent aggregate certification gate.

| Issue | Engineering outcome | Boundary |
| --- | --- | --- |
| [#160](https://github.com/WenHsuanYu/SimpleMatch/issues/160) | Live Gateway admission observations | Source `6b62425` passed the local deployed PRE_OPEN-to-healthy-production-observations-to-authenticated-explicit-open smoke without synthetic reports. Risk/Matching identity comparison remains required; Kafka/consumer full identity attestation and identity copying are out of scope. The later stale-recovery streak fix is covered by local controller regressions, not that earlier deployed smoke. Remote delivery status is tracked in the issue. This is not full-local, production, or #162 business certification. |
| [#161](https://github.com/WenHsuanYu/SimpleMatch/issues/161) | Canonical local-profile deployability | The selected 38 GiB reference host fits the explicitly partial Matching fleet profile by declared requests; the full profile exceeds that reference but remains runnable with a visible warning and retained budget evidence. Both profiles have rendered, checked-in request baselines, and every Kubernetes run records a fresh host comparison before image builds. The prior 20 GiB / 4 GiB / 1 GiB optimization targets remain removed. |
| [#162](https://github.com/WenHsuanYu/SimpleMatch/issues/162) | One deployed end-to-end trading flow | Source `b5eff574` passed the real FIX-originated resting BUY baseline using approved day `2026-08-27`: live Gateway open, one Risk admission, correlated Kafka command/`ORDER_RESTED`, Persistence `RESTING` with zero fills/full leaves, and one Account reservation for 24,300 with zero utilization. Evidence: `out/certification/issue-162-resting-buy-20260827-r5/verdict.json`, PASS with successful restoration. Its nine deployment prerequisites passed; the Kubernetes-only parent remains intentionally PARTIAL. This proves no filled trade, fault recovery, full-local or external production claim; remote delivery remains tracked in the issue. |
| [#164](https://github.com/WenHsuanYu/SimpleMatch/issues/164) | Deployed QuickFIX same-owner recovery | Source `8920af4` passed `out/certification/issue-164-gateway-recovery-20260827-r3/verdict.json` on approved day `2026-08-27`, with successful restoration: stable Service/node/PVC/PV, continuing JDBC session/messages/WAL, actual FIX reconnect/resend, and original-body retry with one Risk admission/outbox/reservation. Recovery took 37,742 ms of 180,000 ms; 36 samples observed at most one active Gateway owner. The pre-restoration gate was healthy and OPEN; restoration proves Ready and removed overrides, not post-restoration OPEN. The Kubernetes-only parent passed all 36 applicable phases and remains intentionally PARTIAL. Remote delivery stays tracked in the issue; Matching replacement, cross-node HA, filled trades and full-local remain outside this evidence. |
| [#168](https://github.com/WenHsuanYu/SimpleMatch/issues/168) | Recovery integration test after one representative recovery | Source `34500c4` passed `out/certification/issue-168-matching-recovery-20260827-r3/verdict.json` with successful restoration on approved day `2026-08-27`: an observed same-node Matching owner replacement, replay catch-up, a new successful FIX cancel and controlled byte-identical event redelivery left Persistence and Account outcomes singular. Recovery took 34,802 ms of 180,000 ms; all three critical consumers reached the new offset without another business revision. The six local negative categories remain fixture coverage, not six deployed faults. All 26 applicable deployment phases passed; the parent remains intentionally PARTIAL. Preserve the original r1 FAIL and interrupted r2 evidence. This proves no restart-caused redelivery, cross-node recovery, filled trade, production exactly-once or full-local claim; remote delivery remains tracked in the issue. |
| [#179](https://github.com/WenHsuanYu/SimpleMatch/issues/179) | Domain-context documentation cleanup | `CONTEXT.md` retains context ownership, domain identities, aggregate and consistency rules, and business language; implementation, configuration, deployment, and certification details are reached through existing maintained references. Documentation verification and remote delivery remain tracked in the issue. |

Terminology: #168 is a **recovery integration test**. The Matching restart is the fault injection;
the test objective is the correctness of the integrated recovery path and its business invariants.
Do not use **composition failure testing** as the category for this work; it is not an established
testing term for this scope.

The former scenario-matrix issues #163, #165, #166, #167, #169, and #170 are closed `not planned`
after requirement disposition. Their closure must not be interpreted as completion evidence for a
scenario that was never run. Issue #185 is closed `completed` because its Phase-DAG implementation
and verification were delivered; optional workstation timing remains measurement rather than an
implementation blocker.

## Detailed inventory

### MR-1: Acquire and normalize official market facts

- **Current status:** `COMPLETED`
- **Target behavior:** An offline repository tool fetches official TWSE and TPEx company,
  instrument, calendar, reference-price, and price-limit data. It selects all Phase 1 eligible XTAI
  and ROCO regular-board common stocks and records explicit reasons for known but unsupported
  instruments. Yahoo Finance is not an authoritative source.
- **Current evidence:** `tools:market-reference-builder` fetches or reads captured official source
  documents, records source provenance/checksums, normalizes XTAI/ROCO facts, and fails closed on
  malformed, duplicate, incomplete, stale, or inconsistent records. Deterministic fixtures and
  endpoint contracts cover all five required official documents.
- **Missing behavior:** None for this capability. Runtime use of the produced artifact belongs to
  #126 and #127.
- **Acceptance criteria:** Deterministic fixtures and live-source contract tests cover TWSE company
  data, TPEx company data, TWSE daily reference/limit prices, TPEx next-day reference/limit prices,
  and the official trading calendar. Every eligible instrument has complete identity, venue, lot,
  tick, reference, lower-limit, and upper-limit facts.
- **Blocking dependencies:** None.
- **GitHub issue:** [#121](https://github.com/WenHsuanYu/SimpleMatch/issues/121).

### MR-2: Build preliminary and final daily artifacts

- **Current status:** `COMPLETED`
- **Target behavior:** D-1 produces a preliminary candidate containing the instrument universe,
  eligibility, and stable routing. On trading-day morning the builder re-fetches every official
  source, re-reconciles the universe, adds the official reference and limit prices, and produces the
  only final artifact that may open the market.
- **Current evidence:** The builder has `candidate` and `final` CLI commands, captures bounded
  review/diff evidence, requires `--approved-by` for finalization, verifies exact final bytes, and
  refuses to overwrite an approved trading-day directory.
- **Missing behavior:** None for this offline build/approval capability. Applying a final delivery
  fragment and admitting orders remain #126, #127, #135, and #138 work.
- **Acceptance criteria:** Approval reviews summary counts, additions/removals, eligibility changes,
  route changes, source checksums, validation results, artifact size, delivery form, and
  `contentSha256`; it does not require manual inspection of every instrument row.
- **Blocking dependencies:** None.
- **GitHub issue:** [#124](https://github.com/WenHsuanYu/SimpleMatch/issues/124).

### MR-3: Define artifact schema, identity, retention, and delivery

- **Current status:** `COMPLETED`
- **Target behavior:** One JSON envelope contains `metadata`, `marketRules`, `marketSnapshot`, and
  `routingPolicy`. Reusable tick tables are normalized at the top level. Instrument facts do not
  duplicate their routing partition.
- **Current evidence:** `shared-java:market-reference-contract` supplies the canonical envelope,
  codec, external checksum, structural validator, and startup validator. The builder retains
  approved output and emits an immutable ConfigMap or digest-pinned OCI data-image contract; the
  shared fixture is verified by both Java and native C++ loaders.
- **Missing behavior:** Runtime mounting and readiness wiring are #126/#127 integration work.
- **Acceptance criteria:** Artifact identity is `tradingDay + contentSha256`. The checksum is not
  embedded in the JSON; it is supplied externally. Every eligible instrument has exactly one route,
  every unsupported instrument has none, and the declared partition count is 15. Approved output
  is retained under `config/market-reference/approved/YYYY-MM-DD/`. Artifacts up to 900 KiB use an
  immutable ConfigMap; larger artifacts use a digest-pinned OCI data image and init container. Both
  mount `/etc/simplematch/market-reference/market_reference.json`.
- **Blocking dependencies:** None.
- **GitHub issue:** [#122](https://github.com/WenHsuanYu/SimpleMatch/issues/122).

### MR-4: Assign stable routes within fixed capacity

- **Current status:** `COMPLETED`
- **Target behavior:** Exactly 15 partitions exist, each with capacity for 150 instrument order
  books. Existing eligible instruments keep their previous partition; removals disappear; new
  instruments go to the least-loaded partition with the lowest partition ID breaking ties. The
  initial baseline sorts by `(venueMic, symbol)` before applying the same least-loaded rule.
- **Current evidence:** `StableRoutingAllocator` implements deterministic baseline allocation,
  prior-route retention, capacity diagnostics, 15-by-150 enforcement, and bounded route diffs;
  fixtures prove deterministic rebuild and incremental behavior.
- **Missing behavior:** None.
- **Acceptance criteria:** Rebuilding from identical inputs is byte-identical; adding one instrument
  does not move existing eligible instruments; no partition exceeds 150; more than 2,250 eligible
  instruments fails the build.
- **Blocking dependencies:** None.
- **GitHub issue:** [#123](https://github.com/WenHsuanYu/SimpleMatch/issues/123).

### MR-5: Remove the runtime Market Reference stack

- **Current status:** `COMPLETED`
- **Target behavior:** No runtime Market Reference process, PostgreSQL snapshot/routing tables,
  outbox, Debezium connector, Kafka topic, Risk projection consumer, or Matching routing-policy
  ingress remains.
- **Current evidence:** The offline builder remains the artifact authority. The former publisher
  module, Flyway jobs/migrations, Debezium connector, Kubernetes runtime/configuration, Risk
  routing projection/resolver, native policy ingress, and obsolete routing-policy protobuf were
  removed. Risk and Matching use the shared startup artifact identity and final command envelope.
- **Missing behavior:** None for the repository-owned project target. The fresh #119 run passed the
  rendered Kubernetes, migration, workload, connector, CDC, fleet, and retained-provenance gates.
- **Acceptance criteria:** Repository search finds no runtime publication or consumption of
  `market-reference.snapshots` or `market-reference.routing-policies`; Risk and Matching readiness
  prove the mounted artifact identity instead.
- **Blocking dependencies:** None. MR-1 through MR-4, RM-1, and ME-1 are complete, and the fresh
  source-aligned local production-like verification passed.
- **GitHub issue:** [#119](https://github.com/WenHsuanYu/SimpleMatch/issues/119), section B; its
  native blockers are the replacement issues above.

### RM-1: Load the artifact in Risk and publish Matching commands

- **Current status:** `COMPLETED`
- **Target behavior:** Risk loads and validates the final artifact once at startup, resolves each
  eligible instrument to its explicit partition, persists the artifact identity and partition with
  Admission, and publishes `MatchingCommand` records to `matching.commands` through its outbox.
- **Current evidence:** `DailyMarketReferenceArtifactLoader` validates the mounted daily artifact at
  Risk startup; `DailyArtifactAdmissionRoutingResolver` persists its identity and explicit route;
  `MatchingBarrierOutboxFactory` writes Open/Close barriers to all 15 partitions; and focused
  resolver, barrier, transaction, Flyway, and application-context tests pass. The repository-local
  PostgreSQL/Kafka Connect/Kafka CDC contract also passes, including connector pause/resume and
  exact record delivery. A separate native fixture has verified the local `matching.commands` to
  `matching.events` broker path. The local Kubernetes overlay now contains two in-cluster Debezium
  workers, and the certification runner registers the Risk and Account outbox connectors only
  after Flyway completes, then requires both connectors and their tasks to report `RUNNING`. The
  retained source-aligned production-like runs completed the Risk
  connector, Kafka profile, Kubernetes workload, and retained-provenance phases.
- **Missing behavior:** None for the repository-owned project target. The offline builder and
  production artifact approval workflow remain MR-1 through MR-4 work rather than being supplied by
  Risk. External deployment values remain promotion-template work.
- **Acceptance criteria:** New order, cancel, `TRADING_DAY_OPEN_BARRIER`, and
  `TRADING_DAY_CLOSE_BARRIER` records target explicit partitions 0-14. Recovery never recomputes an
  admitted route. No command is published for a stale or mismatched artifact.
- **Blocking dependencies:** MR-3, MR-4, and KC-1.
- **GitHub issue:** [#126](https://github.com/WenHsuanYu/SimpleMatch/issues/126).

### ME-1: Build the native single-writer Matching runtime

- **Current status:** `COMPLETED`
- **Target behavior:** Each native `matching-N` contains a Kafka ingress thread, preallocated SPSC
  input ring, one CPU-pinned single-writer core owning at most 150 order books, preallocated SPSC
  output ring, and Kafka publisher/offset coordinator. The core performs no network or disk I/O,
  locks, or post-warmup allocation.
- **Current evidence:** The native runtime has two preallocated C++20 Disruptor SPSC
  ingress/output rings and a single-writer price-time order-book core capped at 150
  instruments. A Disruptor SPSC channel also carries librdkafka completion callbacks.
  The channels use cache-line-isolated monotonic sequences, power-of-two typed storage,
  acquire/release publication, terminal consumer gating, and explicit full-capacity
  backpressure. The writer reserves the mathematical worst-case event burst plus one
  `EndOfInput` marker before changing core state; output indices and the terminal count are checked
  before publication coordination. The runtime also has command decoding, direct
  partition assignment, output backpressure, a librdkafka adapter, lifecycle executable/probes, and
  deterministic CTest coverage, including a bounded-capacity benchmark smoke and a Close Barrier
  regression that covers both sides of an order book, plus explicit input-ring, output-ring, and
  order-book-capacity checks. The capacity report now compares native state checksums and
  deterministic serialized event bytes, and also records the benchmark process's effective CPU
  affinity when pinning is requested; without an explicit CPU set, the deployed binary pins the
  writer to the first CPU in its effective cgroup cpuset. A `MatchingRuntimeSupervisor` now starts
  the writer parked, validates the recovery boundary before release, propagates terminal failures
  out of band, observes ownership independently, and bounds shutdown draining. The production
  binary uses the supervisor for Kafka ingress, the pinned writer, asynchronous publication
  coordination, and contiguous commit handoff. CTests cover the startup gate, affinity failure,
  terminal alert, and threaded driver path.
  A local broker smoke and a disposable kind smoke have consumed real `matching.commands` records
  and published acknowledged `matching.events` records.
- **Missing behavior:** None for the repository-owned local target. The deployed evidence does not
  certify external hardware or a production cluster, which are not required by this project. Those
  runtime adapters must not enter the Matching core hot path.
- **Acceptance criteria:** The same ordered command stream and pinned binary produce identical state
  checksums and event bytes. Ring exhaustion never overwrites, drops, or expands heap storage.
  Output backpressure stalls safely and drives the accepted admission policy.
- **Blocking dependencies:** MR-3, RM-1, and KC-1. ME-2 builds on this capability rather than
  forming a circular prerequisite.
- **GitHub issue:** [#127](https://github.com/WenHsuanYu/SimpleMatch/issues/127).

### ME-2: Recover from Kafka and enforce trading-day barriers

- **Current status:** `COMPLETED`
- **Target behavior:** `matching.commands` is the authoritative replicated input journal. An Open
  Barrier defines the daily replay baseline; a Close Barrier expires ROD orders and closes the
  partition deterministically. PVC metadata is an acceleration index, not the authority.
- **Current evidence:** `PartitionReplayCoordinator` models explicit partition assignment,
  Open/Close barriers, command de-duplication, retained-record replay, output ACK tracking, and a
  contiguous commit watermark. A bounded `InputOffsetLedger` now maps every accepted process-local
  `InputSequence` (including deduplicated inputs) to its Kafka offset, accepts out-of-order
  completion without crossing an incomplete prefix, and releases only completed contiguous entries.
  CTests cover the ledger, coordinator handoff, replay, and barrier invariants. The native
  librdkafka adapter now exposes bounded retained batches, committed/end offsets, seeking, and
  synchronous commits; the runtime replays the PVC baseline (or scans for a retained Open Barrier)
  in bounded batches through the pinned writer before live polling. Async delivery reports map back
  to publication IDs, retain unresolved output until a terminal delivery result, retry ambiguous
  results before admitting later input, and never commit before the output ACK. Tests cover commit
  acknowledgement loss, ambiguous delivery retry, bounded replay, and graceful shutdown behavior.
- **Completed evidence and limits:** The canonical three-broker local run exercises a real deployed
  process crash, normal Matching Pod replacement, single-broker loss with data-plane continuity,
  same-PVC ISR rejoin, and one kind worker stop with same-worker recovery. The worker-stop run also
  passed per-event correlation, zero-loss/duplicate checks, bounded replacement/replay limits, and
  same Pod UID/Node/PVC/PV continuity. Native tests cover the bounded local-day retained replay,
  output ACK and contiguous commit rules, crash windows, shutdown, and barrier fail-closed behavior.
  PVC loss, destructive storage takeover, and cross-node takeover remain outside this toy project's
  local completion contract. External production certification remains outside the project boundary.
- **Acceptance criteria:** Outputs are ACKed before the input offset becomes completed; commits
  never cross a gap. Crash windows may replay identical events but cannot lose an accepted command.
  A missing retained Open Barrier fails closed. No periodic order-book snapshot is added unless the
  recovery certification misses its SLO.
- **Blocking dependencies:** ME-1 and KC-1.
- **GitHub issue:** [#128](https://github.com/WenHsuanYu/SimpleMatch/issues/128).

### ME-3: Publish deterministic Matching Events

- **Current status:** `COMPLETED`
- **Target behavior:** `matching.events` carries `ORDER_RESTED`, `TRADE_EXECUTED`,
  `ORDER_CANCELLED`, and `ORDER_EXPIRED`. One trade event describes both maker and taker legs.
- **Current evidence:** `matching_runtime_v1.proto`, the native event encoder, deterministic
  event/trade identity, output/match indices, raw-byte hash fixtures, and Java envelope parsing are
  implemented and covered by native and shared-contract tests. The native idempotent producer now
  checks delivery callbacks, and a local broker smoke has verified acknowledged event publication
  and the deterministic record key; the disposable kind smoke observed two published event keys and
  retained that count across a normal Matching restart. The retained source-aligned production-like
  runs also completed the three-broker topic, image-lock, workload, and fleet gates.
- **Missing behavior:** None for the repository-owned project target. External broker operation and
  production promotion remain outside the project's acceptance boundary.
- **Acceptance criteria:** `eventId` derives from identity version, trading session, partition,
  command, and output index; `tradeId` uses command and match index. Event type is not part of
  `eventId`. Consumers hash the exact Kafka record value bytes. Same ID/same hash is a duplicate;
  same ID/different hash is quarantined as a deterministic violation. C++ golden bytes parse in
  every Java critical consumer.
- **Blocking dependencies:** ME-1 and KC-1.
- **GitHub issue:** [#129](https://github.com/WenHsuanYu/SimpleMatch/issues/129).

### PS-1: Permanently store trades and order-fill legs

- **Current status:** `COMPLETED`
- **Target behavior:** Persistence consumes every `matching.events` partition and atomically stores
  inbox identity/hash, one immutable trade, maker/taker order-fill legs, and order projections.
- **Current evidence:** Flyway V3 creates a raw-hash inbox, immutable `trades` and `order_fills`,
  projections, progress, and quarantine. The critical consumer applies a final Matching Event in one
  transaction and commits its Kafka acknowledgement only afterward; focused store, consumer, and
  migration tests pass. The retained critical-consumer production-like evidence and integrated
  cross-service run cover the deployed Persistence path.
- **Missing behavior:** None for the repository-owned project target. External production deployment
  evidence is a future promotion concern, not a project blocker.
- **Acceptance criteria:** DB commit precedes Kafka offset commit. IDs use 32-byte binary columns
  with exact-length checks; quantities are `BIGINT` shares; prices are `BIGINT` in 1/10,000 TWD;
  trading day is `DATE`; partition is constrained to 0-14. PostgreSQL outage is buffered by Kafka
  and never blocks the Matching hot path directly.
- **Blocking dependencies:** ME-3.
- **GitHub issue:** [#130](https://github.com/WenHsuanYu/SimpleMatch/issues/130).

### AC-1: Apply Matching Events to Account Authority

- **Current status:** `COMPLETED`
- **Target behavior:** Account consumes `matching.events` as a critical consumer and applies both
  sides' fills or terminal releases exactly once in local transactions.
- **Current evidence:** Flyway V7, the final-event account application service, durable inbox,
  payload hash validation, maker/taker fill mapping, quarantine, and manual acknowledgement are
  implemented and covered by focused and application-context tests. The retained critical-consumer
  production-like evidence and integrated cross-service run cover Account's deployed delivery path;
  the independent Account reservation-RPC cutover is tracked separately by AR-1.
- **Missing behavior:** None for the repository-owned project target. External production
  certification is not required.
- **Acceptance criteria:** Inbox claim, payload-hash validation, account/reservation mutation,
  lifecycle outbox, and inbox completion commit atomically. A failed record never lets a later
  record overtake it.
- **Blocking dependencies:** ME-3.
- **GitHub issue:** [#131](https://github.com/WenHsuanYu/SimpleMatch/issues/131).

### AR-1: Migrate Account reservation RPC to the final v2 contract

- **Current status:** `COMPLETED`
- **Target behavior:** Risk and Account use one typed v2 reservation boundary for the durable
  Admission saga. The RPC carries accepted identities, whole-share quantity, fixed-point monetary
  values, reservation terms, and typed outcomes without legacy string parsing in domain behavior.
- **Current evidence:** The typed v2 Protobuf contract carries the reservation identity, venue-qualified
  instrument, side, whole-share quantity, fixed-point price/notional, and lifecycle outcome. Account
  exposes a v2 server adapter over the existing Account Authority, persists the venue MIC, and
  includes it in retry equivalence. Risk's production reservation client uses the v2 stub with a
  bounded deadline and preserves validation, conflict, unavailable, and internal Account failures.
  Equivalent retries replay one outcome and conflicting request reuse maps to a typed conflict. The
  Account adapter validates the shared v2 metadata envelope before persistence, and the repository
  caller guard proves non-Account production services do not construct the v1 RPC client. Focused
  contract, Account transaction, Risk gRPC-boundary, Risk identity, and repository-local saga
  recovery tests pass.
- **Missing behavior:** None for the repository-owned project target. External production deployment
  proof and staging/production configuration are promotion-template work.
- **Acceptance criteria:** The Account transaction remains service-owned and no Risk transaction is
  held across the RPC. Equivalent retries preserve one reservation outcome; conflicting retries are
  typed conflicts; remote success followed by Risk failure recovers without reserving twice.
- **Blocking dependencies:** None; the typed Account Authority and durable Admission foundations
  already exist.
- **GitHub issue:** [#139](https://github.com/WenHsuanYu/SimpleMatch/issues/139).

### FG-1: Deliver Matching Events durably over FIX

- **Current status:** `COMPLETED`
- **Target behavior:** The single QuickFIX Gateway consumes `matching.events` critically, stores a
  durable event inbox and per-order delivery ledger, and emits stable trade, rest, cancel, expiry,
  IOC, and FOK lifecycle reports through a JDBC-backed QuickFIX message store.
- **Current evidence:** Gateway Flyway V1 now creates a durable inbox, exact raw hash evidence,
  delivery ledger, progress, quarantine, and JDBC QuickFIX/J message-store tables. The final-event
  consumer uses strict retry/quarantine, deterministic delivery/Exec identities, and commits only
  after delivery intents persist; focused tests and QuickFIX certification tests pass. The retained
  critical-consumer production-like evidence and integrated cross-service run cover durable Gateway
  delivery and recovery boundaries.
- **Missing behavior:** None for the repository-owned project target. Socket delivery deliberately
  remains at-least-once; an externally operated production session is not required for this project.
- **Acceptance criteria:** Kafka offset commits only after all required delivery intents are
  durable. Socket delivery is at least once; retransmission preserves FIX session semantics and
  stable `ExecID`. Critical lifecycle reports cannot be skipped to an ordinary DLQ.
- **Blocking dependencies:** ME-3. GO-1 composes this consumer's status after durable delivery
  exists rather than forming a circular prerequisite.
- **GitHub issue:** [#132](https://github.com/WenHsuanYu/SimpleMatch/issues/132).

### MD-1: Build the non-critical market-data projection

- **Current status:** `COMPLETED`
- **Target behavior:** A separate runtime projection consumes `matching.events` and builds
  rebuildable last-trade and top-five order-book views. It is not the offline Market Reference
  builder.
- **Current evidence:** `services/market-data-projection` owns a Flyway projection/inbox/outbox,
  ordered final-event consumer, complete top-five/last-trade snapshot encoder, delayed retry/DLQ,
  rebuild service, durable `marketdata.events` publication intents, and Redis cache repair path. The
  `marketdata-streamer` consumes complete snapshots from that topic and exposes a bounded public
  gRPC subscription with venue-qualified and symbol-only filters. A protected projection replay
  reset endpoint and Kubernetes base/overlay resources are now present. Focused projection and
  streamer tests pass. The repository-local Compose environment includes Redis with AOF persistence,
  and the production profile enables the projection and Redis settings. The retained local
  production-like run for revision `10ba747c1ce8abd474468cd1b77042ebd1eaf505` and projection image
  digest `sha256:f537b22e2ea35302230ecd4e5a84279cd0ff297e7df409880e409a029d7e624c`
  passed deterministic replay through the public gRPC subscription, PostgreSQL durability during
  Redis outage, Redis repair, restoration, 15-partition Matching isolation, and critical-consumer
  state isolation. That retained run predates the publication redesign in #247. The new Local
  path uses an append-only Outbox and a dedicated Debezium Connect group instead of application
  polling. The current #247 normal RF1 fixture verifies all five committed intents against
  independent Kafka observations, including exact payload bytes and first-delivery sequence.
  The #248 focused Local Streamer gate persists the latest accepted instrument sequence and
  original snapshot bytes in its own PostgreSQL schema before fan-out and Kafka acknowledgment.
  An immutable Event ID/business fingerprint receipt also prevents reuse of superseded or
  previously observed stale identities with conflicting content.
  Its real PostgreSQL/Kafka integration test verifies restart/retry at the consumer seam and
  an actual Spring listener that holds the committed offset through 12 failed writes, then
  resumes ordered publication after recovery. The Local migration Job is included in the
  trading profile. The #249 focused subscription gate registers before reading committed latest
  snapshots, delivers bootstrap outside the bounded live queue, filters by instrument and
  rejects overlapping older versions using a delivery watermark. Public broadcaster tests
  exercise the concurrent handoff, transport readiness and slow-subscriber isolation; real
  PostgreSQL/Kafka and loopback gRPC verify a fresh service reconnects to the persisted version
  before Kafka retry and after recovery. The #250 focused RF3 CDC recovery fixture verifies
  task-owner process loss and peer takeover, retained slot/WAL checkpoint advancement,
  output leader election, total broker outage and exact delivery of nine committed intents
  after recovery. Single-broker loss did not establish uninterrupted CDC publication;
  publication resumed after broker rejoin. The #251 focused RF3 lost-slot fixture verifies actual
  removal of the inactive test slot, retained-intent recovery across a fenced snapshot boundary,
  exact duplicate/stale replay and post-handoff streaming checkpoint, with six logical intents
  in eight physical records. These focused results do not re-certify deployed
  Kubernetes, measured resource protection, end-to-end replay convergence or
  Staging/Production; those boundaries remain separate.
- **Intentionally excluded:** The authorized private notification stream remains a separate
  compatibility boundary; only the public snapshot stream is in this entry. The local result does
  not claim external production promotion or exactly-once network delivery.
- **Acceptance criteria:** Projection failure does not affect Matching, permanent trade storage,
  Account, QuickFIX, or admission. Delayed retry/DLQ is allowed because the view can be rebuilt.
- **Blocking dependencies:** ME-3.
- **GitHub issue:** [#133](https://github.com/WenHsuanYu/SimpleMatch/issues/133).

### QS-1: Build the required Query capability and Redis read models

- **Current status:** `COMPLETED`
- **Target behavior:** A required Phase 1 `query-service` exposes read-only order, execution,
  account-summary, and active-market-reference views from query-owned PostgreSQL and Redis
  projections. It is non-critical to trading admission but not optional for release completion.
- **Current evidence:** `services/query-service` now provides the separate Spring service, Flyway
  inbox/checkpoint/read-model schema, asynchronous final Matching and Account lifecycle consumers,
  versioned read APIs, active-artifact installation seam, freshness metadata, replay reset, and
  optional Redis read-through fallback. Cache read and write failures fall back to the durable
  PostgreSQL projection. Focused H2 projection and cache-fallback tests pass. The current source
  revision also passes the query-service, certification, Kafka, Kubernetes, and critical-consumer
  contract suites. The retained production-like run passed in namespace
  `simplematch-local-cert-20260901-180937-1202218`; its companion Query verdict is `PASS` with 9/9
  checks for deterministic rebuild, PostgreSQL fallback, freshness restoration, Redis rebuild,
  active-processing liveness, and critical-path isolation. Earlier Desktop attempts that stopped
  before deployment remain historical diagnostics, not current blockers.
- **Missing behavior:** None for the repository-owned project target. The service-context test also
  proves the shared canonical-DSN/pool adapter and no competing `spring.datasource.*` source.
  External production certification is not a prerequisite.
- **Acceptance criteria:** Query never reads another service's database or scans Kafka synchronously.
  Redis can be deleted and rebuilt; misses/outages fall back to PostgreSQL; responses disclose
  freshness; and Query failure cannot pause any critical trading component.
- **Blocking dependencies:** MR-3, ME-3, and AC-1.
- **GitHub issue:** [#137](https://github.com/WenHsuanYu/SimpleMatch/issues/137).

### Query HTTP security follow-up — separate from historical QS-1 acceptance

- **Current status:** `PARTIAL`
- **Implemented boundary:** [QS1-01 / #188](https://github.com/WenHsuanYu/SimpleMatch/issues/188)
  introduces validated opaque Query identities, operations-read Freshness, independent operator
  rebuild and minimal probes. [QS1-02 / #189](https://github.com/WenHsuanYu/SimpleMatch/issues/189)
  adds explicit Account Summary grants, concealed 404, the minimal v1 projection-state envelope
  and one PostgreSQL repeatable-read snapshot. Account cache reads/fills are bypassed.
  [QS1-03 / #190](https://github.com/WenHsuanYu/SimpleMatch/issues/190)
  adds trusted durable Order ownership, explicit grants and the same snapshot/minimal-envelope
  contract, with Order cache reads/fills bypassed. Synthetic credentials are provisioned before
  deployment; Query receives verifiers only. [QS1-04 / #191](https://github.com/WenHsuanYu/SimpleMatch/issues/191)
  adds existing-parent authorization for Executions, rejects entire mixed-identity collections and
  keeps parent/collection/diagnostics in the same snapshot with no response-cache reads/fills.
  [QS1-05 / #192](https://github.com/WenHsuanYu/SimpleMatch/issues/192) adds the authenticated exact
  Market GET, shared artifact instrument validation and a PostgreSQL snapshot-associated envelope
  without Account Grant/operations-read requirements. All four business routes bypass Redis reads/fills.
  [QS1-06 / #193](https://github.com/WenHsuanYu/SimpleMatch/issues/193) adds run-scoped deployment
  approval, zero-overlap credential generations, controlled grant revocation and Principal disablement.
  Its focused two-replica Lab verifies transport rejection or positive runtime fencing, failed V2
  activation/recovery, captured-boundary Kafka catch-up and full teardown before fresh identities/data.
- **Verification boundary:** Actual HTTP filter tests, immutable-policy/credential tests and the
  existing runner-owned PostgreSQL test seam provide focused local evidence. This is not the
  final Phase 1 security certification or a new production-like deployment claim. The
  [authentication runbook](../../../services/docs/query-service/archive/opaque-authentication.md) and
  [Account read runbook](../../../services/docs/query-service/archive/account-read-authorization.md) record
  exact checks and distinguish application policy snapshots from deployed revocation.
  The [Order runbook](../../../services/docs/query-service/archive/order-read-authorization.md) additionally
  bounds concurrent ownership changes and maintains the existing Redis TLS/ACL test boundary.
  The [Executions runbook](../../../services/docs/query-service/archive/execution-read-authorization.md)
  maps whole-collection integrity and PostgreSQL concurrent update/deletion tests to requirements.
  The [Market runbook](../../../services/docs/query-service/archive/market-read-authorization.md) records verified
  artifact replacement/deletion snapshots, all-route cache non-use and revised key expectations.
  The [lifecycle runbook](../../../services/docs/query-service/archive/lab-policy-lifecycle.md) records complete
  `runtime-r13` evidence at source `f0cbe62`, including forced-stop attempts and verified process
  exit within the approved Lab bounds and two verified namespace/process/data teardowns. This covers Account lifecycle
  fixtures, Operations and Market permissions; it does not replace aggregate cross-route certification.
- **Remaining:** #194 owns final Phase 1 acceptance. Its
  [collector integration slice](../../../services/docs/query-service/certification-integration.md)
  wires private per-route credentials, run-bound fixture selection, minimal business envelopes
  and operations-authenticated placement diagnostics. Tool/PostgreSQL evidence is distinct from
  the still-pending deployed cross-route/cross-replica/cross-lifecycle aggregate.
  Gateway/OAuth/mTLS/cache phases require their own approvals.
  Historical #137/#138 results remain preserved; this follow-up does not reopen those issues.

### GO-1: Operate one Gateway admission authority

- **Current status:** `COMPLETED`
- **Target behavior:** One Gateway starts `PRE_OPEN` and exposes `status`, `open`,
  `pause-new-orders`, `interrupt-market`, and `close-day`. It automatically closes at session end
  and automatically pauses new orders when critical readiness becomes unsafe.
- **Current evidence:** The Gateway now starts `PRE_OPEN` with the five accepted admission states;
  it keeps cancellation available only during `NEW_ORDERS_PAUSED`. A pure
  `TradingSystemStatusEvaluator` verifies 15 owners, identities, recovery/lag, quarantine, Kafka
  topology, stale status, and critical-consumer age. The controller requires three fresh ready
  observations to open, auto-pauses/interrupts, auto-closes in Asia/Taipei time, never auto-reopens,
  records operations in Flyway V2, and exposes a fixed five-command application boundary. Focused
  state-machine, controller, audit, ingress, migration, and application-context tests pass. The
  stale-recovery regressions require three new healthy reports after an expired reporting gap,
  with or without a monitor cycle; status polling cannot qualify and recovery cannot auto-open.
  Evidence exactly five seconds old remains within the unchanged freshness threshold. The
  retained integrated production-like run completed the Gateway, workload, health, metrics, and
  retained-provenance phases.
  Issue #160 additionally passed the source-aligned actual-collector admission smoke on
  2026-10-06 Asia/Taipei at source `6b62425`: authenticated explicit open, eight healthy OPEN samples
  over seven seconds, durable accepted-open audit, no synthetic observations, unchanged safety
  settings, and verified operator-token/Pod-template restoration. Evidence is retained under
  `out/certification/issue-160-admission-smoke-20261005-r3/`. The separate bootstrap selected 46
  passing phases but remains `PARTIAL`; Compose/full-local and #162 business flow are not claimed.
- **Missing behavior:** None for the repository-owned project target. The authenticated HTTP adapter
  remains disabled by default and does not invent live facts; external production certification is
  outside the project target.
- **Acceptance criteria:** `open` verifies Risk, 15 Matching owners, identical day/artifact/schema/
  algorithm versions, recovery lag zero for three checks, no quarantine, and critical-consumer
  readiness. Status silence over five seconds pauses new orders. Oldest unprocessed critical event
  warns at 30 seconds and pauses at 120 seconds. Identity or artifact inconsistency interrupts the
  market. Recovery never auto-reopens. Zero market activity remains Ready.
- **Blocking dependencies:** RM-1, ME-2, PS-1, AC-1, FG-1, and KD-1.
- **GitHub issue:** [#135](https://github.com/WenHsuanYu/SimpleMatch/issues/135).

### KD-1: Deploy and fence the fixed Matching fleet

- **Current status:** `COMPLETED`
- **Target behavior:** A 15-replica StatefulSet maps pod ordinal directly to partition. Each pod has
  a `ReadWriteOncePod` PVC and a per-partition Kubernetes Lease, and receives the artifact through
  the accepted ConfigMap or OCI path.
- **Current evidence:** `LeaseFencedPartitionOwnershipPermit` blocks native assign, replay, match,
  output, and commit without a confirmed permit, and self-fences after five seconds of lease
  uncertainty. A 15-replica StatefulSet, headless Service, `ReadWriteOncePod` PVCs, per-partition
  Lease RBAC/resources, OCI-data-image patch, PDB, CPU/affinity policy, native Kubernetes Lease and
  Kafka adapters, executable readiness/liveness probes, manifest tests, and recovery runbook are
  present. A fresh single-node local kind run started all 15 Matching Pods with their individual
  Lease holders and `ReadWriteOncePod` PVCs after valid per-partition Open Barriers were published.
- **Missing behavior:** None for the repository-owned project target. The local 15-owner run uses
  the documented 2 GiB local resource override and a single-node, local-image profile, and the
  complete local gate verifies the fleet, Lease ownership, RWOP PVCs, barriers, readiness, and
  rollout. Production CSI behavior, CPU Manager static policy, production-shaped resource capacity,
  and an externally operated target cluster remain template-only promotion evidence.
- **Acceptance criteria:** `matching-N` cannot poll, replay, match, publish, or become Ready without
  its partition permit. Lease uncertainty for five seconds self-fences the runtime. Replacement
  waits for storage and Lease ownership, replays, and reaches Ready before operator reopen. The
  production overlay retains the requested three dedicated CPUs and CPU-manager/static-policy
  settings as a later promotion template; external CPU-manager certification is not a project
  acceptance criterion.
- **Blocking dependencies:** ME-1 and ME-2.
- **GitHub issue:** [#134](https://github.com/WenHsuanYu/SimpleMatch/issues/134).

### PD-1: Harden the cross-service deployment and security baseline

- **Current status:** `COMPLETED`
- **Target behavior:** Every Phase 1 Java workload and retained connector uses reusable Kubernetes
  bases/overlays, service-owned migration and CDC jobs, authenticated encrypted transport,
  least-privilege policy, business-role readiness, structured safe application logs, basic
  health/metrics endpoints, and the key delivery/recovery metrics needed by the local lab.
  Matching-specific ownership and fencing remain in KD-1.
- **Current evidence:** `deploy/k8s/base` and local/staging/production overlays now cover the
  Java services, retained QuickFIX/Matching resources, service ConfigMaps/RBAC, one-shot service-
  scoped Flyway Jobs, startup/readiness/liveness probes, non-root/read-only containers, scoped
  NetworkPolicy, digest-pinned promotion templates, external Secret contracts, Kafka SASL/TLS,
  PostgreSQL CA mounts/TLS parameters, and Account/Risk gRPC mTLS. Spring services include Actuator,
  all application services expose the basic health/info/metrics endpoint, and critical delivery
  paths register Micrometer counters and observations. The local resilience contract also rejects
  raw FIX message logging and unsafe account-payload templates. `./gradlew manifestCheck`
  validates schemas and basic workload probes across all three overlays. The executable local overlay now also contains the node-local PostgreSQL
  singleton, disposable Redis cache, three-broker KRaft StatefulSet, bounded Flyway/PostgreSQL
  readiness gates, and explicit Kafka topic provisioning. S4 retires the older static fixture matrices
  under the [owner-amended scope](../../plans/archive/shell-test-reduction-s4.md). PostgreSQL
  URI TLS parameters are preserved by the shared adapter.
  Risk now owns a durable `matching.commands` delivery observer that correlates exact Debezium
  event identities, proves its Kafka consumer group is caught up before refreshing admission lag,
  and exports backlog, oldest-event-age, and durable-refresh-timestamp gauges. The retained local
  gate registers all three service-owned connectors and executes the disposable connector
  outage/recovery check before the main Compose phases. Its full Kubernetes profile also pauses and
  resumes the Risk connector while
  checking durable lag, Actuator gauges, exact event observation, health endpoints, and sensitive
  ECS logs. The overlays structurally require ECS service/environment logging. The retained
  source-aligned production-like run passed all 62/62 phases, including all three connector
  registrations, CDC recovery, workload/fleet, and retained-run provenance; evidence is under
  `out/certification/issue-138-20260904-post-squash/`.
- **Missing behavior:** None for the repository-owned project target. Complete OpenTelemetry
  propagation/collection, a Prometheus server, dashboards, external alerts, and a tracing backend
  are future observability work rather than side-project completion blockers.
  Real registry digests/endpoints/CIDRs, environment-owned Secrets, external Flyway runners, and
  environment-owned collector/agent installation remain future promotion-template work. The
  committed overlay values are deliberately placeholders and cannot be treated as a live external
  security or observability gate.
- **Acceptance criteria:** Required secrets and staging/production security fail closed. Applications
  do not migrate at startup. Connectors can reach only their owning outboxes. Liveness represents
  process health; readiness represents business-role availability. Local checks can inspect the
  basic health/metrics endpoints and the required delivery/recovery metrics. Structured logs expose
  no secrets, complete account payload, or raw FIX payload by default.
- **Blocking dependencies:** KC-1, RM-1, PS-1, AC-1, AR-1, FG-1, MD-1, QS-1, GO-1, and KD-1.
- **GitHub issue:** [#138](https://github.com/WenHsuanYu/SimpleMatch/issues/138).

### CF-1: Use the shared Boot-managed Account DataSource adapter

- **Current status:** `COMPLETED`
- **Target behavior:** Account persistence uses the canonical `simplematch.postgres.dsn` through
  shared Boot DataSource auto-configuration; Account owns only schema and pool policy, Flyway does
  not start through datasource creation, blank/malformed/unsupported DSNs fail closed, and H2
  profiles remain usable for tests.
- **Current evidence:** `SimpleMatchDataSourceAutoConfiguration` is registered through Boot's
  auto-configuration imports and Account supplies `account_service`, pool size four, and a stable
  pool name. The Account context test supplies a competing `spring.datasource.url` and verifies the
  canonical H2 DSN wins; typed settings and malformed/unsupported DSN tests pass.
- **Missing behavior:** None in the repository slice; production PostgreSQL TLS credentials remain
  an environment Secret contract under PD-1.
- **GitHub issue:** [#140](https://github.com/WenHsuanYu/SimpleMatch/issues/140).

### KC-1: Provision durable Matching Kafka topics

- **Current status:** `COMPLETED`
- **Target behavior:** Repository-managed infrastructure provisions `matching.commands` and
  `matching.events` with 15 partitions, replication factor 3, minimum ISR 2, delete-only cleanup,
  30-calendar-day retention, disabled unclean leader election, and disabled automatic topic
  creation. Producers use `acks=all` and idempotence.
- **Current evidence:** `config/kafka/matching-production.properties` and the non-certifying local
  profile define the exact topology and producer policy. Repository scripts provision and
  fail-closed validate both topics, including every partition and topic-wide replica identity set,
  leader/ISR membership, broker safety settings, non-compaction, producer `acks=all`/idempotence,
  and workload-based 30-day capacity/headroom evidence. Fixture tests cover one- and two-broker
  loss, leader loss, unsafe ISR/broker state, unsafe producer settings, insufficient capacity, and
  refusal to use the RF1 local profile. The local certification runner passes the producer and
  capacity evidence to this validator; the durability runbook documents sizing, headroom, alerts,
  and the local failure matrix. Existing Risk and native Matching producers already enforce the
  required producer settings.
- **Missing behavior:** None for the repository-owned project target. External Kafka ownership,
  external disk measurements, and external production certification remain promotion-template work.
- **Acceptance criteria:** Local production-like readiness fails if partition count or durability
  settings differ. Neither topic is compacted. Thirty days of the certified workload fit with
  operational headroom. Local replication factor 1 cannot pass the production-shaped durability
  gate.
- **Blocking dependencies:** None for the repository-owned project target.
- **GitHub issue:** [#125](https://github.com/WenHsuanYu/SimpleMatch/issues/125).

### PC-1: Certify capacity, latency, and recovery

Issue #202 subsequently retired the standalone CPU-affinity/capacity
report wrapper and the separate deployed Matching report collector. Their
results below are historical evidence for their original source, not current
executable commands. The current S5 native owner is `./gradlew nativeTest`;
selected deployed behavior belongs to Kubernetes verification. This does
not establish new performance or abrupt process-crash acceptance.
The current `verifyKubernetes` resting-buy scenario now selects a separate
run-owned Matching `SIGKILL` after its existing Pod-replacement and
controlled-duplicate checks. It requires same-Pod recovery, the completed
cancel input offset, and a subsequent real FIX order. This is current
source coverage, not executed final-source R22 evidence. It does not prove
crash-induced redelivery or production endurance.

- **Current status:** `COMPLETED`
- **Target behavior:** A reproducible benchmark fixes hardware, CPU affinity, wait strategy,
  150-book distribution, workload mix/depth/rate, warmup, and measurement definitions.
- **Current evidence:** `simplematch-matching-capacity-benchmark` runs a fixed 150-book distribution
  with explicit warmup and measured iterations, records core p50/p99/p99.9/max latency, throughput,
  peak RSS, and measured loss/duplicate counters, and the wrapper records the host, CPU shape,
  requested CPU set, and effective benchmark-process affinity in a JSON report. The benchmark now
  replays the same workload on a fresh core and fails when measured and replay state, event fields,
  or serialized event bytes differ. It is a direct-core integrity/capacity gate, not a production
  performance claim. A separate opt-in #217 Core envelope test fills 150 books with 1,024 buy and
  1,024 sell orders each, then rejects one extra order per side. It checks deterministic event
  key uniqueness and compares serialized key/value digests and state across two runs.
  This proves 307,200 simultaneous
  Core resting orders, but not the Kafka coordinator, Pod memory limit, or high-capacity template.
  `scripts/run-matching-deployed-certification.sh` now collects read-only
  deployed evidence for the canonical cluster: StatefulSet/pod readiness, Pod UID to Node and
  image identity, 5/5/5 placement, process CPU allowance, cgroup CPU quota, PVC/Lease snapshots,
  and the native benchmark report. It returns `INCOMPLETE` when the deployed fleet or required
  Kafka/recovery measurement file is absent; it cannot turn a native benchmark into deployed Kafka
  evidence.
- **Completed evidence and limits:** Fresh deployed evidence covers marker-batch zero-loss/duplicate
  checks, per-event latency correlation, process-crash replay, normal Pod replacement, one worker
  stop and same-worker recovery, 15-pod 5/5/5 placement, writer CPU-allowance evidence, and local
  60-second replay/120-second replacement bounds. A separate broker replacement evidence run proves
  one broker Pod loss, two-broker data-plane continuity, and same-PVC ISR recovery. The bounded
  local-day profile fixes 150 books, 34 measured iterations, 10 cycles, 102,000 commands/events,
  a 256 resting-order bound, warmup, rate, deterministic checksums, RSS, latency percentiles,
  throughput, and zero loss/duplicates. The local PVC request envelope is 87 GiB and is logical
  local-path reservation rather than immediate allocation. S5 retired that separate repeated native calibration profile.
  The [disposition](../../plans/archive/shell-test-reduction-s5.md) records the coverage loss and retained CTest owners.
  Historical resource totals remain evidence for their original profiles. Those earlier totals were
  about 38.63 GiB steady and 45.75 GiB including one-shot Jobs. The current rendered full overlay
  requests 41.7421875 GiB steady and 47.8671875 GiB including all Jobs; the explicitly partial
  Matching fleet selection requests 34.2421875 GiB steady and 34.3671875 GiB including its Job
  against the 38 GiB reference host budget. These are declared local requests, not observed RSS
  or a production capacity claim. The calculations and limits are in `deploy/k8s/README.md`.
  The profile is not a 24-hour wall-clock endurance run, and external hardware, cluster, or
  production certification is not part of this project's target.
- **Acceptance criteria:** Report core and Kafka end-to-end p50/p99/p99.9/max, RSS, ring occupancy,
  commands/events per second, and zero-loss recovery. Engine replay reaches lag zero within 60
  seconds after Lease/baseline/Kafka availability; total replacement target is 120 seconds. If
  full-day replay misses 60 seconds, open a separate snapshot design issue. No microsecond-level
  external production claim is made by this repository gate.
- **Blocking dependencies:** ME-1, ME-2, ME-3, KD-1, and KC-1.
- **GitHub issue:** [#136](https://github.com/WenHsuanYu/SimpleMatch/issues/136).

### CL-1: Retire pre-release compatibility and superseded runtime seams

- **Current status:** `COMPLETED`
- **Target behavior:** Remove migration-only v1 order/Risk/Matching seams and every superseded
  runtime Market Reference path after replacement consumers are ready. Preserve FIX
  anti-corruption, WAL-to-Risk mapping, persistence mapping, and Java/C++ wire fixtures.
- **Current evidence:** #120 and #139 are complete. The implementation removes Risk v1 admission
  storage/outbox seams, Account v1 transport, obsolete Matching contracts and topic settings,
  runtime Market Reference publication/projection, and migration-only schemas/jobs. Final Java and
  native fixtures, Flyway checks, rendered Kubernetes contracts, and focused service tests pass.
- **Missing behavior:** None for the repository-owned pre-release target. The fresh #119 run passed
  all 59 phases, including the v2-only deployment contract, service-scoped Flyway jobs, CDC
  delivery, 15-pod fleet, and retained-run provenance.
- **Acceptance criteria:** No production caller, persisted required state, external consumer, or
  recovery path depends on a removed seam. All replacement paths preserve identity, ordering,
  retry, recovery, and error semantics. Repository validation remains truthful.
- **Blocking dependencies:** None. All replacement capabilities above and the #119 source-aligned
  local production-like gate are complete.
- **GitHub issue:** [#119](https://github.com/WenHsuanYu/SimpleMatch/issues/119); completed
  predecessor work is recorded in [#120](https://github.com/WenHsuanYu/SimpleMatch/issues/120) and
  [#139](https://github.com/WenHsuanYu/SimpleMatch/issues/139).

## Delivery order and issue mapping

GitHub Issues are the executable task source of truth. The accepted native sub-issue hierarchy under
[#10](https://github.com/WenHsuanYu/SimpleMatch/issues/10) records the historical dependency order;
all Phase 1 issues in this inventory are now completed:

1. [#121](https://github.com/WenHsuanYu/SimpleMatch/issues/121),
   [#122](https://github.com/WenHsuanYu/SimpleMatch/issues/122),
   [#123](https://github.com/WenHsuanYu/SimpleMatch/issues/123), then
   [#124](https://github.com/WenHsuanYu/SimpleMatch/issues/124).
2. [#139](https://github.com/WenHsuanYu/SimpleMatch/issues/139) may proceed independently;
   [#125](https://github.com/WenHsuanYu/SimpleMatch/issues/125) and
   [#126](https://github.com/WenHsuanYu/SimpleMatch/issues/126) establish the command path.
3. [#127](https://github.com/WenHsuanYu/SimpleMatch/issues/127),
   [#128](https://github.com/WenHsuanYu/SimpleMatch/issues/128), and
   [#129](https://github.com/WenHsuanYu/SimpleMatch/issues/129).
4. [#130](https://github.com/WenHsuanYu/SimpleMatch/issues/130),
   [#131](https://github.com/WenHsuanYu/SimpleMatch/issues/131),
   [#132](https://github.com/WenHsuanYu/SimpleMatch/issues/132), and
   [#133](https://github.com/WenHsuanYu/SimpleMatch/issues/133) after #129.
5. [#137](https://github.com/WenHsuanYu/SimpleMatch/issues/137) follows its artifact, Matching Event,
   and Account lifecycle blockers.
6. [#134](https://github.com/WenHsuanYu/SimpleMatch/issues/134) and
   [#135](https://github.com/WenHsuanYu/SimpleMatch/issues/135), then the integrated cross-service
   deployment/security gate in [#138](https://github.com/WenHsuanYu/SimpleMatch/issues/138).
7. [#136](https://github.com/WenHsuanYu/SimpleMatch/issues/136).
8. [#119](https://github.com/WenHsuanYu/SimpleMatch/issues/119) cleanup completed after its native
   blockers passed.

The parent architecture program [#10](https://github.com/WenHsuanYu/SimpleMatch/issues/10) is closed
as completed. Existing delivery-policy issue [#92](https://github.com/WenHsuanYu/SimpleMatch/issues/92)
remains the retained Risk/Account outbox foundation. [#87](https://github.com/WenHsuanYu/SimpleMatch/issues/87)
and #93-#99 are closed historical records for the superseded runtime Market Reference/legacy
delivery program; they do not prove the new Matching path complete.
