# S5 requirement disposition and integration

Owner: [#202](https://github.com/WenHsuanYu/SimpleMatch/issues/202).
Authority: the 2026-11-02 owner amendment in [#196](https://github.com/WenHsuanYu/SimpleMatch/issues/196).
Starting source: `01926d56a51370f27cecfded276e56f28fb777f8`.
Starting Shell inventory: 148 tracked files and 29,512 physical lines.

## Acceptance and scope

Review each responsibility before selecting its implementation.
Retain core behavior and basic negative cases at the existing public test seam.
Retire obsolete checks with their dedicated fixtures, callers, and phases.
Do not create Java copies of source matchers or completed migration checks.

S5 remains incomplete until the following requirements have evidence:

- Every retained requirement has an authoritative owner and executes through one local Gradle entry point.
- The entry includes native and Flyway verification and prepares its required deployed resources automatically.
- Dedicated and disposable cluster modes preserve ownership, diagnostics, restoration, and exact cleanup.
- Missing, skipped, stale, or omitted retained results cannot produce complete PASS.
- Partial and focused results retain their limited claims and current source, run, and image identities.
- Superseded orchestration and dedicated compatibility support are removed with their delivered replacement.
- Tracked Shell totals meet both minimum gates: 51 files and 10,476 physical lines.
- A fresh complete run validates the final integrated executable source.

The historical [S0 ledger](shell-test-reduction-s0/requirements.md) provides requirement IDs and navigation.
The dispositions below supersede only the named responsibilities.
Other S0 requirements remain unresolved for S5 until reviewed and recorded here.
An unresolved requirement blocks its deletion and complete acceptance.

## Remaining review rule

The owner reiterated: do not over-engineer or over-verify.
The S0 list does not automatically make every historical scenario or assertion mandatory.
Use existing service, dependency, native, and Kubernetes owners for current core behavior.
Review each remaining legacy responsibility for an independent current purpose before retaining it.
Record a coherent retirement and its coverage loss before deleting its dedicated support.
Do not build a second verification framework or copy historical Shell assertions into Java.

## Accepted execution order

The owner accepted two sequence refinements in [#202](https://github.com/WenHsuanYu/SimpleMatch/issues/202):
P0 requirement decisions → P1/P2 Native and H2 work → P5a minimal Gradle entry → P3/P4 retained gaps → P5b final integration/retirement → P6 acceptance.
P5a connects existing test owners early; it cannot report complete PASS while retained coverage is unresolved or unexecuted.

[#203](https://github.com/WenHsuanYu/SimpleMatch/issues/203) owns focused hosted CI and final program acceptance.
It may use the fresh #202 complete-local evidence when only CI wiring, documentation, or metadata changes.
Runtime/build inputs, test definitions, complete-local scenario selection, and acceptance semantics must remain unchanged.
Preserve the evidence's original source/run/image identities and prove that later differences are outside those inputs.
Relevant input or semantic changes require a fresh complete-local run. Selected hosted CI still executes on the final head.

## Completed phase and source checks

This disposition precedes deletion and execution of the remaining verification.
It concerns R03 and R26, not retirement of transaction or reservation behavior.

| Responsibility and former implementation | Disposition and remaining owner | Intentional verification loss |
| --- | --- | --- |
| Completed Phase 5 source-pattern gate, `scripts/archive/check-phase-5-gate.sh` | Retire the archived file and builder-name/source-pattern checks. The transaction policy and offline Market Reference architecture remain authoritative. | No automatic broad HTTP-class matcher. That matcher also rejected permitted internal service observation. Source review owns the prohibition on exchange calls in the trading path. |
| Completed Phase 6/7 checklist and artifact gate, `scripts/archive/check-phase-6-7-gate.sh` | Retire completed checkbox and exact-file-location checks. Existing Account/Risk behavior tests remain the verification owners. | No automated assertion about completed plan checkboxes or historical class/migration paths. |
| Transaction document structure, `scripts/check-transaction-acceptance-criteria.sh`, its dedicated test, and `ci-transaction-criteria.yml` | Retire the Markdown-heading framework and its CI job. Preserve the transaction policy, historical plan, and behavioral review requirements. | No automatic heading, policy-link, or required-field matcher. This checker never proved transaction behavior. |
| Completed Account v1/v2 transition, `scripts/check-account-reservation-v2-cutover.sh` | Retire source-location, deleted-type, and configuration-string checks. Reuse the existing Account v2 gRPC and Risk saga tests. | No standalone matcher for reintroduced v1 source, exact stub construction, server registration, or TLS text. Compilation, service tests, manifest checks, and review retain their own scopes. |

Existing test owners include:

- `AccountReservationApplicationServiceTransactionTest`: reservation/outbox atomicity and rollback.
- `OrderAdmissionApplicationServiceTransactionTest`: durable admission/outbox state, replay, and transaction boundaries.
- `AccountReservationV2GrpcServiceTest`: typed Account RPC behavior.
- `AccountReservationSagaRecoveryIntegrationTest`: actual Account v2 RPC, separate local transactions, and pending recovery without duplicate reservation.
- `GrpcAccountReservationClientAccountIdentityTest`: Account identity across the typed client seam.

At the S5 starting revision, these transaction suites used disposable H2 databases.
Those historical results do not establish PostgreSQL or deployed Kubernetes behavior.
The owner now requires removal of H2, with a separate mock-or-PostgreSQL decision for every case.
The existing `verifyPostgres` and `verifyKubernetes` owners retain those distinct scopes.
No service implementation, immutable analysis policy, historical report, or runtime deployment changes in this retirement group.

Current documentation removes the retired commands.
The frozen S0 inventory and baseline remain historical records of the old paths.

## Native verification owner

R22 retains the native CMake/CTest suite and its actual command processing, replay, and integrity checks.
Gradle `nativeTest` configures, builds, and executes those existing tests directly.
The public test seam is the Gradle task and its fresh CTest JUnit report.
The initial acceptance invocation failed because that task did not exist.
Acceptance requires an actual native suite run, positive discovered tests, and no skipped or disabled results.
Normal CMake/vcpkg build caches remain permitted. CTest executes again on every invocation.

Retire `scripts/run-matching-local-depth-certification.sh` without translating its ten-cycle loop or aggregate report.
The existing `MatchingPartitionRuntimeDriver` local-day test owns bounded 10,000-command replay.
The existing `simplematch_matching_capacity_benchmark` CTest owns command/event integrity and deterministic checksums.
The intentional loss is the independent repeated 102,000-command calibration and its report schema.
Repeated calibration adds no separate basic functional requirement under the amended scope.
Historical ten-cycle reports remain unchanged. This retirement makes no new soak, throughput, or deployed recovery claim.
The separately consumed capacity launcher and deployed Matching scenarios remain pending their own cutover.

## Remaining static snapshots and unused aliases

R01 retains the shared `manifestCheck` owner from S4.
Retire `scripts/validate-local-resilience-contract.sh` and its inline Ruby snapshot assertions.
Its current callers are documentation procedures, not the deployed recovery runners.
The intentional loss is independent matching of exact replica counts, placement, PDB values, tolerations, probe timing, and logging source patterns.
Retirement also removes independent checks for declared resource requests/limits, Flyway deadlines and PostgreSQL wait initialization, and application metrics exposure.
Canonical kind/StorageClass file-presence checks and the topic-provisioning Job presence check also retire.
Schema validation and basic probe policy remain. They do not replace those exact assertions or prove runtime recovery.
Runtime placement, dependency recovery, and serving requirements remain pending their own S5 dispositions and execution.

Remove three compatibility aliases without adding replacements:

- `scripts/lib/critical-consumer-certification-matching.sh` only sources the canonical `matching-status.sh` helper. Current runners source that canonical helper directly.
- `scripts/test-critical-consumer-certification-matching.sh` only invokes the canonical `matching-status-contract.sh` test.
- `scripts/test-critical-consumer-kubernetes-config.sh` only invokes the canonical `deployment-contract.sh` test.

The canonical helpers and tests remain available for their current consumers.
Alias deletion removes alternate invocation paths and no independent assertion.
The frozen S0 inventory remains unchanged.

## Native dependency preparation blocker

The first `full-native-dev` invocation exceeded its 15-minute configure deadline while vcpkg built gRPC.
This was a failed invocation, not a native-test PASS. No child compiler remained after termination.
Its dependency plan selected future RPC, PostgreSQL, Redis, and observability libraries.
Current CMake targets do not consume those capabilities.

Keep `full-native-dev` on `tests`, `messaging`, and `json-config` plus the manifest's core dependencies.
Retain `BUILD_TESTING=ON`, `SIMPLEMATCH_ENABLE_MESSAGING=ON`, and all existing native targets and test registrations.
The optional capability definitions and dependency versions remain unchanged.
This removes unused dependency preparation from the actual verification path, not a native test or product capability.
Validate the corrected preset through the same Gradle/CMake/CTest interface with a new evidence directory.

## PostgreSQL smoke scope

R02 retains actual service-owned migrations and validation against disposable PostgreSQL.
The smoke exercises actual Gradle task wiring, which direct Flyway API tests do not cover.
`PostgresIntegrationTest` remains the small owner for one migrate/validate invocation and evidence that each configured owner has applied migrations.
Existing SQL constraint probes remain during the H2 cutover.
After service suites use real PostgreSQL, retire duplicate probes whose current behavior those suites own.
Existing Query HTTP/JDBC tests retain their own real PostgreSQL business behavior.

Retire the local smoke's repeated Flyway run, empty-history checks, default-encoding assertion, table-name catalog, forced query-plan checks, and Gateway collector snapshot check.
These checks are not all necessary to establish that current service migrations work on PostgreSQL.
The intentional loss is independent local verification of those catalog, plan, repeat, and collector-report details.
External plan/schema operators keep their existing explicit scope and current consumers.
The retired Gateway snapshot helper loses its dedicated padding fixture, JSON baseline, Gradle inputs, and Shell alias.
Keep the Gateway runtime SQL collector while it still has live scenario consumers.
No new Java verification layer or assertion matrix replaces the retired checks.

## P0 findings for the first shared entry

The ordinary service test task is not a complete list of retained owners.
Gateway deliberately separates its in-process FIX/JDBC certification from `test`.
The complete entry must select `certificationTest` explicitly; opt-in external FIX endpoints remain operator scope.
Native complete-local selection must use `full-native-dev` to include messaging, while focused presets keep their narrower scope.

Query currently runs the same JDBC/HTTP classes in both `test` and `postgresJdbcTest`.
Merge execution ownership before adding the aggregate: keep those classes in `test`, make `postgresJdbcTest` depend on it, and select only the additional collector class in the latter task.
Keep Redis TLS/ACL verification with `redisSecurityTest` through `verifyDependencies`.
Acceptance: the Gradle graph schedules the ordinary Query suite once and the additional collector once, with no deleted business assertion or required exclusion.
The ordinary suite retains its existing exclusions; it must not acquire a Python/psql collector prerequisite.
Validate wiring without Docker now; complete Query execution remains required after Docker access is restored.

Existing dependency owners retain PostgreSQL migrate/validate and RF1/RF3 exact CDC observations, connector/broker recovery, and crash redelivery.
They do not establish Kubernetes worker recovery or the public FIX-to-downstream chain.
`verifyKubernetes` currently owns the bounded Risk admission/outbox/Kafka scenario, with its existing build/lifecycle/cleanup support.
R11–R21 and the remaining deployed R22 claims still require explicit P3/P4 dispositions before their old runners can be removed.
No deletion of those unresolved deployed responsibilities is approved merely by the component results above.

The Query task-wiring dry-run completed successfully with `test` followed by `postgresJdbcTest`, each scheduled once.
Evidence: `/tmp/simplematch-202-query-task-wiring.log`.
Dry-run `SKIPPED` labels mean no test executed; this is task-graph evidence only and does not satisfy runtime acceptance.

## Trading-day source matcher retirement

Retire `scripts/test-local-certification-trading-day.sh` and its Local Resource Lifecycle CI call.
This script matches exact Shell assignments, function names, and adjacent source lines, then checks GNU `date` against a fixed timezone example.
It does not invoke the actual live-input guard or submit an order.
Those source-layout and operating-system checks do not merit migration under the owner's test-value rule.
The intentional loss is automatic enforcement of the exact Taipei default expression and guard-to-release source adjacency.
Keep the runtime trading-day guards and their current callers unchanged. This retirement is not evidence that stale-day rejection or deployed order handling passed.
Acceptance: remove this checker and its active CI caller, preserve historical inventory entries, and introduce no replacement source matcher or date-library test.

Keep the current workload adapter's unresolved-image negative check until its runtime caller moves.
Keep the old skip-semantics test while the aggregate Shell engine remains active: it exercises occupied-evidence rejection, failure propagation, fresh execution, and PARTIAL results.
Its historical phase IDs/report layout need no one-for-one replacement. P5 must retain the underlying safety rules through existing framework owners.
After the trading-day source matcher retirement, the worktree contains 136 tracked Shell paths still present and 28,815 physical lines.
Both reduction gates remain unmet. No runtime verification result follows from this retirement.

## Review cadence

The owner requires two-axis review at a completed sequence milestone, such as P3, rather than after every small slice.
Use focused checks during implementation. At the milestone, review standards and specification, fix concrete findings, and verify the affected behavior.
Do not repeat two-axis review for routine intermediate edits.

## Critical-consumer invocation alias retirement

Retire `scripts/run-critical-consumer-failure-certification.sh`, which only forwards arguments to the canonical runner.
Remove its dedicated existence/executable/help assertions from `deployment-contract.sh` and update current runbook commands.
The canonical failure runner and all actual failure/recovery assertions remain.
The intentional loss is the historical alternate command path; it has no independent scenario or verdict.
Acceptance: current commands use `scripts/end-to-end/critical-consumers/run-failure-certification.sh`, and no active consumer requires the alias.

The retained deployment contract passed after alias removal; no deployment was executed.
Current Shell worktree totals are 135 files and 28,806 physical lines, still above both minimum gates.

## P0 critical business requirement decisions

Integrate Gateway and Matching recovery after the new public FIX baseline instead of adding another baseline deployment.
Retain actual reconnect/resend, stable claim identity and singular durable effects; retire the Gateway runner's independent WAL/journal byte-prefix matrix, continuous owner sampling and duplicate report fixtures.
Existing WAL/session tests own file integrity; this cutover makes no new concurrent-owner or node-failure claim.
Retire the callback-counter unit case in `FixRecoveryProbeTest`; actual FIX reconnect/resend owns recovery. Retain its body-digest case, which distinguishes altered order terms from advancing session headers.
Retire `FixCancelProbeTest`'s positive field-copy case in favor of the real post-recovery cancel; retain its Pending Cancel and unrelated-order rejection case. Reuse `MatchingEventObservationMain` and `MatchingEventRedeliveryMain` without translating their Kafka algorithms.
For R11, use one actual PostgreSQL outage with critical consumers running, plus a held routed Matching process. Retire simultaneous removal of all consumer Pods; the new scenario makes no combined Account/Persistence process-restart claim. R12 verifies automatic pause of new orders and actual FIX rejection, rather than treating stale input as terminal day closure.
Retain terminal `close-day` as a distinct core workflow: the Gateway must initiate Risk-owned Close Barriers, Matching must expire the resting order, and downstream consumers must release the reservation and persist the terminal state. Run this last in the same deployed scenario. Automatic ingress pause does not prove terminal closure. Reuse the existing Kafka Close Barrier observer; do not port its Shell predicate matrix or add another deployment.
The terminal scenario checks the selected expiration in all three consumer inboxes and the corresponding business state. Retire the separate all-partition consumer high-watermark report and predicate fixtures; this scenario makes no broader backlog-drain claim.

| Requirement | Decision and retained value | Current owner and cutover condition |
| --- | --- | --- |
| R13 public resting order | Keep the real FIX → Risk/outbox → Kafka/Matching → Persistence/Account correlation. Component tests cannot detect cross-service identity or delivery wiring defects. Merge the standalone normal run into the pre-fault baseline of the retained recovery scenarios in complete-local selection; do not add a third identical baseline-only deployment. | Deployed Jupiter verified this chain in the canonical resting-buy run. The dedicated Shell entry point, Ruby verdict, and isolated result fixtures are retired; shared SQL remains a Java test input. |
| R14 Gateway same-owner recovery | Keep one restart, retained FIX session/WAL, reconnect/resend, original-order retry, and singular durable effects. A successful database replay does not prove protocol recovery. | Deployed Jupiter verified the selected restart, FIX recovery, and unchanged business facts. Existing WAL/session tests own file integrity. The old node-local WAL prefix matrix and continuous sampler are retired, not copied. |
| R15 Matching business recovery | Keep one selected-owner replacement with replay progress, a new cancel, and explicit byte-identical redelivery with singular downstream effects. Ready alone cannot prove recovered business processing. | Deployed Jupiter verified the selected owner, replay, cancel, and controlled redelivery. The dedicated Shell/Ruby reports are retired. Native replay and service inbox tests retain independent local seams. Do not claim that the restart caused redelivery. |
| R11 critical-consumer failure | Keep actual deployed fail-closed and eventual durable-delivery behavior. The old mixed-outage runner is not equivalent to a normal restart. | Deployed Jupiter verified one actual PostgreSQL outage, held Matching publication, ingress rejection, and durable recovery. The mixed consumer-Pod outage runner and its static sequence/verdict contracts are retired under the P0 decision. No simultaneous Account/Persistence Pod failure is claimed. |
| R12 Gateway close/open safety | Keep authenticated transitions, actual eligibility, automatic stale-observation pause, restoration, and terminal day close. Successful OPEN alone cannot prove these distinct protections. | Deployed Jupiter verified the selected open, pause, real FIX rejection, recovery, and terminal close. Gateway service tests retain policy branches. The old terminal-close runner and all-partition consumer-drain matrix are retired. |

The canonical resting-buy run proves the selected R11–R15 live behavior.
The dedicated R11–R15 Shell/Ruby scenario chains are retired after their
last-caller and independent-value reviews. The Query runner still consumes
shared observation helpers, so these helpers remain until the P4 cutover.

## P4 Query disposition before implementation

| Responsibility | Decision and owner | Remaining gap or intentional loss |
| --- | --- | --- |
| R18 exhaustive Python route/read matrix | Retire the duplicate matrix when its runner moves. Keep `QueryOrderHttpTest`, `QueryExecutionsHttpTest`, `QueryAccountSummaryHttpTest`, and `QueryMarketHttpTest` as HTTP/PostgreSQL authorization owners. | Keep a basic authenticated deployed read of actual projected business data. Service tests do not establish Kafka-to-HTTP deployment wiring. |
| R18 obsolete Redis response seeding and comparison | Retired the deployed legacy-cache fixtures, old Redis-key mutation and verifier check. Existing HTTP tests prove no cache reads, fills, clears, or fallback to foreign/stale envelopes. | No separate deployment-wide legacy-cache mutation report. This retires completed compatibility verification, not PostgreSQL-only reads, real Redis outage, or fail-closed ownership. |
| R18 Python collector selection contract and Java process wrapper | Retire with the old fixture-discovery collector. The new observation must select its own actual order/event identities. Do not port scratch fixture discovery or hardcoded migration-version assertions. | `QueryCollectorPostgresContractTest` currently launches Python; it is not an independent service requirement. Its removal waits for the collector's last consumer. |
| R18 replay/isolation and R19 policy lifecycle | Keep unresolved until their runtime boundaries are reviewed. Reuse existing rebuild and policy tests for local behavior. | `QueryAccountPolicySnapshotHttpTest` explicitly tests a separately activated snapshot, not effective revocation or replica convergence. It cannot justify deleting the deployed lifecycle requirement. |

### P4 R18 duplicate deployed read-matrix retirement

The deployed Query runner no longer executes the separate Python
100-plus-observation authorization matrix per Pod or creates
`read-matrix.json`. The associated Shell collector and redundant
`deployedReadMatrix` Java verdict check have been removed. The
`query-security-phase1/2` verdict version is retained and now contains
**ten** checks rather than eleven. The previous eleven-check R18
checkpoint and the original twelve-check #194 PASS are historical
source-scoped reports, not evidence produced by the current runner.

The required basic actual Kafka-to-HTTP evidence remains:
`run_matching_fixture` submits the real public FIX cross,
`wait_for_query_fixture` selects its completed Order/Execution from the
durable Query projection and PostgreSQL ownership, and
`capture_query_snapshot` reads the selected Order, nonempty Executions,
Account summary and Market Reference through authenticated public HTTP.
The same business data is verified during actual Redis loss and after
bounded projection replay. R21 separately verifies two Query Pods'
readiness/liveness, immutable image/UID and authenticated operations
serving. Service HTTP/JDBC tests retain the denied-account, missing-parent,
minimal-envelope and no-store rules.

At this R18 retirement checkpoint the loss was **intentional**: the
independent Python deployed runner stopped reporting its exhaustive
X/Y/missing-order cross-Principal matrix and static V1 matrix count.
Service tests retain the full HTTP authorization contract. The later
selected R19 Jupiter lifecycle now checks a source-backed five-Principal
V1/V2/V3 matrix on both live Query replicas (420 HTTP cells in the
focused r2 PASS described below). It is integrated into the same deployed
business/lifecycle run, not a restored independent Python matrix or a
second exhaustive certification framework. `read_matrix.py` and
`read_fixtures.py` cannot yet be removed:
`security_lab.py`, `operator_boundary.py` and a PostgreSQL collector
contract still import them. Their last-consumer review belongs to R19.
The original R18-only cut did not prove effective revocation or two-replica
policy replacement; the subsequent r2 R19 result has its own bounded scope.

The scoped cutover passed the managed Query `postgresJdbcTest`, all 17
current Query CI contracts, the retained Python read-matrix and operator
boundary tests, the ten-check Java verifier, and static analysis. The
source/image provenance checks passed in an isolated clean source
snapshot, while `verifyAllScope` remains fail-closed. These are not a
new deployed Query acceptance run. The resulting tracked Shell inventory
is **113 files / 23,666 physical lines**, still above the minimum S5
maximums of **51 files / 10,476 lines**. No Python module was duplicated
or moved merely to reduce the apparent Shell count.

R19 keeps one actual two-replica policy replacement. Stop the old generation
and verify that its tasks exited before activation. Verify revoked grants,
disabled Principals, and old-credential rejection through both new replicas.
Keep source/run/image binding and bounded catch-up for captured Account events
published during the stop. Reuse service authorization tests for broad route
semantics; the later selected Jupiter C/Y/D matrix covers the five named
Principals against actual FIX/Query resources across V1/V2/V3, without
restoring the independent Python matrix.
Retire the Python Lab's separate approval database, event timeline, collector-credential export protocol, and restart/reinitialization simulation. Also retire its comment-only same-version edit, never-launched historical-image candidate, and deliberately unschedulable second replica. These verify a synthetic orchestration authority, not the startup-only product policy. The fresh-run/no-resume lifecycle must reject collisions and must never restore the revoked generation after a failure. This retirement loses the Lab approval-record and partial-activation recovery claims. It does not establish production revocation guarantees.

### P4 R19 synthetic negative-scenario cut

The first R19 cut removes the never-launched incompatible-image preflight
candidate, comment-only same-version change, simulated missing approval record
and runner reinitialization, and intentionally unschedulable second V2 Pod.
No second-Replica placement mutation or separate recovery attempt replaces
these tests. The older `rollback-rejections.json` and
`partial-activation.json` reports are no longer produced. This intentionally
retires the negative synthetic Lab authority/partial-activation assertions,
not the real Query startup-only policy enforcement.

The current Lab still performs its source-controlled image import, owned
namespace preflight, the old-generation stop and exact process drain, new
normal two-Pod activation, per-replica C→Y grant revocation and disabled-D
Principal checks, old-credential rejection, and bounded Account Kafka
catch-up after pause. The separate stateful approval DB/ordered timeline,
collector-credential export protocol and nine authority-only contracts are
now retired. The real CLI callers were replaced by direct read-only fixture
inspection and concrete run/namespace/image/Pod/task evidence; no new mutable
approval registry was introduced. Historical #193 evidence is not relabelled
as product policy revocation or fresh source-aligned deployment acceptance.

The existing full-local Query/FIX fixture checker also used
`policy-authority.py` as a subprocess just to run its read-only
`inspect-bundle` command. Before retiring the stateful Lab approval
CLI, the controlled private-bundle parser was extracted into
`lib/policy_bundle.py`. `certification_security.py` now calls this
pure function directly; the retained Lab now calls the same parser
for generation identity and rotation checks. The parser still rejects invalid grants, duplicate keys,
incoherent verifier/token identities, foreign ownership and widened
file permissions. It is explicitly included in the CDC/full-local
runtime source fingerprint, so a changed parser invalidates retained
source identity. This is a necessary shared input-security component,
**not** a replacement approval database. Its real runtime callers have
been migrated, and the unused stateful authority CLI has been deleted.

The read-only extraction passed all seven Query/FIX certification
fixture tests, both production-like input contracts, all nine interim
Lab authority tests, and all 17 Query lifecycle CI contracts. The two
strict provenance checks passed in an isolated clean source snapshot.
`verifyAllScope` remains fail-closed. This is not a fresh deployed
Kubernetes policy-rotation PASS. The tracked source now has **113 Shell
files / 23,665 physical lines**, **four Ruby files** and **29 Python
files**. Both Shell reduction gates remain unmet.

The earlier R19 synthetic-cut contract/JUnit/static checks passed on their
own source revisions. The current direct-observation cut requires its own
focused contract and provenance verification; no source-aligned deployed
Kubernetes policy replacement has been run yet. Both S5 Shell reduction
minimums remain unmet, and `verifyAllScope` remains fail-closed.

### P4 R19 direct observation ownership cut

`security-lifecycle.py` and `lib/security_lab.py` no longer call the Lab
approval subprocess. They inspect each controlled private fixture directly,
require stable identity digests, next-version progression and zero shared
credential verifiers, and fail on changes to inspected policy/credential bytes.
Actual namespace UID/run label, locked local and CRI image configuration,
mounted policy digest, surviving old Query tasks, both replacement replicas,
old-token rejection and bounded Account catch-up remain checked. The direct
`generation-N-fence.json` and `generation-N-serving.json` records contain
observations, not Lab state transitions or client material. A failed activation
never re-deploys the revoked generation; teardown stays exact-owned.

Removed `policy-authority.py` (255 physical lines), its authority-only contract
(266 lines), its sole CI invocation and the Lab's approval/collector-export
callers. Retained meaningful fixture negative checks, including special-file
rejection and stale generation/credential drift, in the existing fixture
contract. The original `docs/plans/shell-test-reduction-s0/script-ledger.json`
is frozen historical inventory, not the current script roster. The current
tracked baseline is **113 Shell files / 23,664 physical Shell lines**,
**four Ruby files and 27 Python files**. R19 direct-observation runtime still
needs a fresh source-aligned Kubernetes run before any live PASS claim; P5b/P6
and both minimum Shell reduction gates remain unfinished.

For R16, retain one actual deterministic projection replay observed through the public snapshot API. Also retain a real Redis outage with durable pending repair and convergence after restoration. `MarketDataProjectionApplicationServiceTest` owns projection transactions, replay identity, conflicts, gaps, and reset scope. `RuntimeMarketDataPublicationTest` uses a fake cache for failure/repair. It does not establish actual Redis integration. Reuse the existing snapshot observer instead of copying its protocol code.
For R17, retain actual public-stream termination, replacement, resubscription, and a fresh complete snapshot through `MarketDataSnapshotRecoveryObserver`. `MarketDataGrpcServiceTest` owns request routing only. Retire the independent all-partition consumer-group ownership report and forced alternate-worker placement from this stream scenario. These add no separate basic public-stream requirement. This cutover makes no full-partition or worker-failure claim. Existing immutable identity, bounded failure, restoration, and cleanup requirements remain.

### P4 R17 public-stream ownership cut

The existing `run-streamer-recovery-certification.sh` remains the one
selected deployed R17 owner until a source-aligned final run succeeds.
Its public Java `MarketDataSnapshotRecoveryObserver` still observes an
initial complete gRPC snapshot, actual stream termination during an
ordinary `Recreate` Deployment restart, a new streamer Pod UID, a
second connection and subscription, and a fresh complete snapshot.
The scenario still uses the same client and local gRPC port, a bounded
window, lifecycle-owned namespace and retained source/image provenance.
Its cleanup still restores the temporary projection replay interface.

The runner no longer patches a `kubernetes.io/hostname` selector to force
another worker, nor does it capture Kafka consumer-group partition
ownership before/after replacement. Those requirements have no
independent R17 acceptance value. A replacement on the original worker
can pass if its UID differs and the old Pod disappears before the
new owner becomes Ready. The verdict no longer emits `nodesDiffer` or
`partitionAssignment`. No all-partition rebalance, worker-loss or
Kafka full-topic ownership claim follows from this scenario.

Before mutation the runner checks the immutable deployed image
against its retained image lock and explicitly requires one
`Recreate` replica. It also requires each observed owner Pod to be
Ready and to use the locked container image. The old Pod's absence
is read through a successful Kubernetes Pod-list response, not inferred
from a possibly unrelated failed `kubectl get`. The focused contract
protects these conditions, the same-node case, the UID change and
the existing port-forward/observer handoff. CI now runs that contract.
The independent Java observer remains unchanged.

This is a scope reduction and code-level test result, not a fresh live
replacement PASS. The separate R16 actual Redis outage/repair and
public replay requirement is not retired. Complete source-aligned
R16/R17 acceptance remains pending.

### P4 R16 source/run provenance and failure cleanup

The existing `run-certification.sh` remains the sole selected R16 deployed
owner for actual deterministic replay through the public gRPC snapshot
API and a real Redis outage with durable PostgreSQL pending-repair and
convergence after restoration. The Java `MarketDataEvidenceVerifier` still
owns its seven named business checks. No duplicate public gRPC protocol
implementation or extra Redis outage has been created.

The runner now requires the retained production-like namespace manager,
matching namespace run ID, an exact clean source revision and verifier
provenance, and immutable Market Data projection/streamer Deployment
images from the retained source lock **before mutation**. This replaces
the previous report-only Git HEAD label with actual fail-closed
source/run/image binding. The retained run path uses the existing
`SIMPLEMATCH_PRODUCTION_LIKE_EVIDENCE_DIR` override when required.

The runtime now records mutation-possible flags **before** scaling Redis
or projection or setting the temporary authenticated replay environment.
Restoration flags clear only after a successful operation, allowing the
EXIT cleanup to retry incomplete restoration and to reject an incomplete
run. After a successful explicit restoration the EXIT trap does not
repeat its rollout probes and risk invalidating an already finalized
verdict. This changes failure handling, not the deterministic replay,
source Kafka offset reset, durable pending-repair, Redis repair, or public
snapshot assertions.

The R16 live Kubernetes scenario has not been rerun for this change.
Java and Shell contract tests establish local behavior only; a full
source-aligned deployment, including actual Redis loss and recovery,
remains mandatory for R16/P6 acceptance.

For R20, reuse `OutboxCdcIntegrationTest` for actual RF1/RF3 broker outage, connector pause/recovery, and worker crash with captured source checkpoints and exact crash-induced redelivery. P3 owns deployed PostgreSQL interruption; R16 owns deployed Redis outage/repair. Retire the duplicate Kubernetes Connect-loss orchestration and its dedicated fixtures after their last callers move. This loses the separate Kubernetes Connect Pod/worker-loss claim; component recovery is not Kubernetes HA evidence.
For R21, merge Query's Redis-outage read check with actual readiness, liveness, authenticated serving, and stable Pod UID/restart-count observations across the configured liveness window. Reuse that same outage and restoration; do not create another placement deployment. Retire repeated placement/report-shape fixtures and exact static probe snapshots. Keep the live probe/serving boundary: a successful business read alone cannot establish liveness or readiness.

For R22, native CTest remains the integrity, bounded replay, and capacity owner. Merge the separate deployed fleet/image inventory into the existing Kubernetes runtime observations. Retire its independent benchmark/report merge and optional CPU-affinity certification wrapper; make no CPU-pinning or production-performance claim.
The old Kafka failure launcher only reclassifies topic/configuration metadata after one broker loss, two broker loss, and restoration. Retire those three classification runs with the old profile-report machinery. Keep actual topology assertions and RF1/RF3 outage/redelivery behavior in `OutboxCdcIntegrationTest`; these do not establish native Matching process-crash recovery.
P3's selected Matching Pod replacement does not close R22's abrupt process-crash boundary. Keep that boundary unresolved until its necessary actual crash/recovery behavior has an owner. Do not infer crash-induced replay from graceful replacement or the separately controlled duplicate event.

## P5a acceptance

Create the root `verifyAll` task and connect existing ordinary Java suites, static analysis, native CTest, manifest, dependency/Flyway, local FIX certification, and Kubernetes owners.
No test assertions move into Gradle. Complete selection defaults native checks to `full-native-dev`.
At the original P5a checkpoint, the entry had to fail before build/deploy/test work because retained P3/P4 requirements had no new owner.
Name those unresolved requirements in a small explicit preflight list; provide no property that bypasses it.
Dry-run must show actual owner tasks, with Query's ordinary suite and collector scheduled once each.
Actual invocation must fail at scope preflight before root-build service tests, native work, or deployment, and leave native evidence absent. Normal Gradle included-build preparation remains permitted.
This is early wiring, not P5b completion or a complete-local PASS.

P5a focused evidence: the task was initially absent (`/tmp/simplematch-202-p5a-red.log`).
The new dry-run schedules existing owners (`/tmp/simplematch-202-p5a-graph.log`).
Actual invocation and `--continue` both fail at scope validation with no service/native/deployment task executed; the selected native evidence path remains absent.
The explicit preflight remains blocking. P3 now has selected live owners, but
its new test assertions still require final-source acceptance. P4/P5b/P6
requirements also remain unresolved.


## Final Ruby and Python removal condition

The owner requires all project Ruby and Python code removed at final delivery: standalone files, embedded programs, runtime dependencies, dedicated fixtures/tests, and callers.
Do not translate each script into Java. Retire obsolete, duplicate, source-layout, and coverage-only responsibilities; reuse existing Java owners for necessary behavior.
Historical results retain their original language and scope descriptions, but no project executable Ruby or Python path remains.
After the R11–R15 retirement slice, the working tree contains 4 tracked `.rb`
files and 28 tracked `.py` files, plus embedded programs and their callers.
These counts describe the removal scope, not a target for equivalent Java files.
Assess each test before changing it. Delete tests with no independent value instead of translating them.
Keep necessary command safety, authorization, credential handling, lifecycle ownership, and cleanup behavior under suitable existing Java owners where possible.
Do not introduce a different scripting language as a replacement.

The Python inventory contains six Query certification library modules, four fixture/policy/lifecycle entry points, seventeen dedicated contract tests, and one recovery HTTP fixture.
Review the seventeen tests individually against retained requirements and existing service/tool tests before deciding their disposition.
The public FIX scenario must use a Java-owned synthetic credential/TLS fixture instead of introducing a new dependency on the Python bundle provisioner.
Classification and removal accompany each delivered responsibility. Update the Issue only after a whole sequence milestone completes.

Ruby test dispositions before migration: retain hard-reset's `healthy`, `absent`, and `dry-run` cases for actual mutation selection. Retain `missing-kind`, `discovery-failed`, and `observation-failed` because failed discovery must stop destructive work. Retain `invalid-role` for identity refusal. Retain `registry-refused`, `namespace-api-failed`, and `pv-api-failed` for failure propagation at distinct cleanup boundaries. Drop exact human-message matching; preserve exit/mutation behavior at the actual command entry point.
The later owner direction removes **all capacity-based preflight checks**
from the selected Kubernetes Jupiter path, including budget calculation,
host/guest memory and CPU thresholds, Docker storage headroom and worker
image-filesystem utilization. The selected preflight no longer runs the Ruby
resource calculator, probe container, or storage capacity script; no
capacity override is necessary. This does not remove the fail-closed
requirements for approved input, source and image identity, Kubernetes
topology, readiness, resource ownership or cleanup. Existing standalone
budget tools and historical evidence remain separate from the selected
Jupiter entry until last-consumer review; actual deployment/runtime resource
failures still fail verification. Do not create a replacement budget framework.

## P3 current implementation and acceptance

`KubernetesBusinessEnvironment` owns build-receipt checks, setup, diagnostics, runtime identity, and exact cleanup for the selected profile.
`resting-buy` runs Account, Risk, Persistence, Gateway, and all 15 Matching owners; RM-1 retains its smaller scope.
The profile selects its service-owned Flyway Jobs and completes them before business startup.
`KubernetesConnectors` registers and observes the Risk and Account CDC owners.

`RestingBuyKubernetesTest` reuses Gateway's `PreparedFixSubmission` test fixture for the public BUY, same-claim Gateway recovery, same-claim Matching recovery, cancel, and exact event redelivery.
`KubernetesCriticalDelivery` owns the PostgreSQL outage and fail-closed ingress scenario.
`KubernetesTradingClose` closes the same session last and observes terminal business effects.
The canonical resting-buy run passed these selected deployed behaviors.
The run did not complete the legacy caller and fixture cutover.
The requirement dispositions above govern the retained assertions and intentional verification losses.

`KubernetesFixCredentials` provisions private server/client identities with JDK keytool and binds one synthetic counterparty to the run's account.
The fixture checks actual mutual TLS and cleanup without reproducing the Python Query policy framework.
`KubernetesPostgres` owns SQL transport and bounded convergence.
`KubernetesMatchingEvents` reuses the existing Kafka observation/redelivery implementations.
Run-owned forwarders stop their own processes; authenticated Gateway operations use actual live eligibility.
Verification fingerprints include shared FIX fixtures and executed SQL; image fingerprints exclude test-only inputs.

The local Matching request is 1 GiB per main container; its limit remains 2 GiB and the fleet remains 15.
The selected profile's 24.367 GiB steady request plus helper/control-plane reserve requires 28.867 GiB.
Docker Desktop reports 37.275 GiB RAM. Swap does not increase schedulable guest RAM.
The bounded [live-03 memory observations](../../../out/verification/issue-202-p3-public-live-03/matching-memory.tsv) supported the local request adjustment; they are not load or production sizing evidence.

The Kubernetes-tool suite and global static analysis passed after terminal-close integration.
Live-07's first preparation stopped for the owner's strict two-axis review. It created no test cluster or deployment ownership receipt. Its refreshed preparation uses a new reviewed build receipt and preserves the interrupted log; the deployed result still uses the fresh live-07 directory.
The review found no confirmed Standards violations and two Spec defects: missing before/after retry equality and a pause window longer than native liveness permits. The fixes compare existing business facts, preserve baseline evidence, and cap paused work at 20 seconds with an independent 10-second restoration budget. The Spec reviewer checked both fixes; the tools suite passed 55 cases with no skips, and global static analysis passed. At that checkpoint, live execution was still required. The later canonical PASS is recorded below.
Earlier failed results remain unchanged. Live-05 and live-06 cleanup passed; each removed only its four nodes and four disposable volumes.

### P3 live acceptance and cutover checkpoint (2026-11-04)

The canonical disposable `resting-buy` run passed on the native Docker Engine.
Its run ID is `f0266058-ab47-45f8-84dc-ca85551fda1b`.
The evidence directory is `out/verification/issue-202-sata-canonical-resting-20261104-1407/`.
The `summary.json` records PASS for assertions, diagnostics, cleanup, and overall status.
All 15 Matching owners became Ready. The run used no manual NetworkPolicy change.
The test used one actual PostgreSQL outage and restored owned resources.
This PASS covers the selected Jupiter scenario, not the complete S5 contract.
The tested Git tree remained unchanged when 26 unpublished commits became 12 commits.

| Requirement | Deployed Jupiter evidence | Remaining cutover boundary |
| --- | --- | --- |
| R11 | `KubernetesCriticalDelivery` holds the routed command, rejects an actual FIX order during ingress pause, removes PostgreSQL, and verifies durable recovery. | The old simultaneous consumer-Pod-loss runner was retired. No combined Pod failure or broader outage matrix is claimed. |
| R12 | `KubernetesGatewayAdmission` and `KubernetesTradingClose` verify opening, automatic pause, recovery, close barriers, and selected terminal effects. | The old close runner and all-partition high-watermark predicates were retired. Keep Gateway policy tests. A reviewed Java assertion now checks each closed owner's runtime state, schema, and unique partition identity. |
| R13 | `RestingBuyKubernetesTest` verifies one real FIX BUY, Risk admission, order delivery, Persistence, Account, and consumer inbox identity. | The legacy normal runner and Ruby verifier are retired. Java still reads the shared SQL observations; keep source-fingerprint coverage. |
| R14 | `KubernetesGatewayRecovery` replaces the owner. The test compares admission, delivery intent, and durable state after a retry. | The old WAL/journal prefix and sampler assertions were intentionally retired. Keep independent Gateway WAL and session integrity tests. |
| R15 | `KubernetesMatchingRecovery` verifies selected-owner replacement, replay, a new cancel, and controlled byte-identical redelivery. | The old recovery CLI/verdict is retired. Keep Native replay and inbox tests. Do not infer full-fleet crash recovery or restart-induced redelivery. |

The old R11–R15 runners and their dedicated contracts had no active caller
after the owner-approved coverage reductions. The original runbooks now
describe retired historical commands, not supported entry points.
The shared SQL observations remain direct Java test inputs.
The canonical live PASS predates this cutover and the new Java close assertions.
It is not a new
source-aligned deployment of the modified tree.

| Legacy group | Caller disposition | Retained value or intentional loss |
| --- | --- | --- |
| Normal and recovery Shell entry | Removed after reviewing the internal Ruby/helper chain and the last legacy CLI option-conflict test. | The actual public FIX/order/recovery behavior has one deployed Jupiter owner. No substitute legacy CLI is retained. |
| Gateway recovery Ruby and fixtures | Removed the sole Shell caller, Ruby unit tests, and result baselines together. | `WalRecoveryJournalTest`, Gateway session tests, and Jupiter retain distinct integrity and business checks. The old node-local WAL prefix and owner sampler matrix is intentionally lost. |
| Matching recovery Ruby and fixtures | Removed the sole Shell caller, Ruby unit tests, and result baselines together. | Jupiter owns selected-owner replay, new cancel, and redelivery; Native replay and service inbox tests keep their independent seams. |
| Shared Shell/FIX/Kafka adapters | Renamed the former resting-buy adapter test to `shared-interface-contract.sh` and removed only obsolete recovery-specific assertions. | Preserve authenticated Gateway operation, automatic-close restoration, port-forward lifecycle, bounded calls, correlated `SENT` completion, and FIX state ownership. |
| Dedicated recovery lifecycle and error contracts | Removed with their sole Shell recovery implementation. | No replacement test for a removed CLI deadline, sampler, or cleanup implementation. Active helpers keep their own tests. |
| Critical failure runner | Retired `run-failure-certification.sh`, the source-order `deployment-contract.sh`, and the runner-specific `verdict-contract.sh`. Updated CI and the historical runbook. | R11 Jupiter covers actual PostgreSQL outage and recovery. The simultaneous Account/Persistence/Gateway Pod-loss, two-second open-to-send, and separate FIX retransmission matrix are not new S5 acceptance claims. Shared Risk/FIX/Kafka Query helpers remain. |
| Terminal close runner | Retired `run-gateway-close-certification.sh`, its private predicates, and `gateway-close-contract.sh`. Updated CI and the historical runbook. | Jupiter covers all Close Barriers, 15 closed owners, selected terminal event, reservation release, and absence of quarantine. Retired the broad consumer-offset and fixture matrix. Query's live projection reader moved to `query-service/lib/order-projection.sh`. |
| Shared SQL observations | `RestingBuyKubernetesTest`, `KubernetesCriticalDelivery`, `KubernetesTradingClose`, and `KubernetesMatchingRecovery` still read the legacy SQL directory. | Keep existing input paths and source fingerprinting until any coordinated migration. Removed only `gateway-session-state.sql`, whose sole reader was the retired Shell recovery helper. |

P3's selected live behavior and R11–R15 legacy runner dispositions are recorded.
The milestone two-axis review and final validation must still close the P3 slice.
It does not require another identical deployment to prove this selected business flow.
Ruby resource budgeting and the remaining Python/Ruby consumers remain explicit retirement work.

#### R13–R15 retirement review (earlier checkpoint)

**Standards:** The retained critical-consumer Shell contracts passed.
The verifier provenance contract also passed in an isolated, clean snapshot
of this change. The workflow YAML parses, all active CI command paths exist,
and `git diff --check` passes. The Kubernetes manifest test passed.
Kubernetes unit tests, Gateway tests, and static analysis passed with cached
task results. No production Java code or Kubernetes manifest changed.

**Spec:** The canonical live PASS proves the selected R13–R15 integration.
It predates this Shell/Ruby retirement and does not certify the new Git tree.
The retired node-local WAL prefix, owner sampler, old report baselines,
and obsolete CLI-specific failure cases are intentional coverage losses.
The Java WAL/session tests and shared Shell/FIX/Kafka contracts remain.
At this earlier checkpoint, R11/R12 legacy runners still needed independent review.
`verifyAllScope` still fails as designed for unresolved S5 requirements.

#### P3 R11–R15 cutover checkpoint

The R11 and R12 final-caller review found no requirement to preserve their
dedicated Shell deployments. The P0 decision retains one actual PostgreSQL
outage and one terminal close in the shared Jupiter resting-buy scenario.
The retired R11 runner also stopped Account, Persistence, and Gateway Pods.
That combined failure claim is intentionally lost. Its separate FIX send
timing, retransmission, static sequence, and verdict checks are not new S5
acceptance criteria. `KubernetesCriticalDelivery` retains the actual
PostgreSQL loss, fail-closed FIX rejection, held command, and durable recovery.

The retired R12 runner checked a separate full-topic consumer drain and
quarantine history. P0 replaces that matrix with the selected order's exact
terminal event in three consumer inboxes and the corresponding business facts.
`KubernetesTradingClose` keeps all 15 Close Barriers and closed Matching owners.
The review found a missing Java closed-runtime guard. The Java test now
requires schema version 1, runtime state `RUNNING`, a matching Pod identity,
and 15 distinct partition IDs before it accepts the closed-owner evidence.
The existing canonical `close-facts.json` independently contains all these
facts. This is an examination of historical evidence, not a new live run.

The two old runners, three dedicated Shell contracts, and the close-only
predicate helper are removed. Shared Query consumers still require
`failure-support.sh`, `failure-recovery.sh`, and other critical-consumer
adapters. Keep them until P4 changes their last callers. Query's projection
reader now resides in `query-service/lib/order-projection.sh`. Its two
functions are byte-identical to their old definitions. No current executable
caller references either retired runner or the old close helper.

Focused checks passed after this cutover: retained critical-consumer Shell
contracts, 16 Query contracts, the provenance contract in a clean temporary
source snapshot, Kubernetes Jupiter unit tests and manifest test, Gateway
tests, and static analysis. Gradle reported 125 tasks, with three executed
and 122 up-to-date. The CI workflow parses and all 30 command paths exist.
`verifyAllScope` still fails before complete verification as intended.
The final S5 source-aligned live deployment is a P6 obligation.

The tracked working tree now contains 123 Shell files and 25,901 physical
Shell lines. It also contains 4 Ruby files and 28 Python files.
The Issue #202 minimum reduction gates (51 Shell files and 10,476 lines)
remain unmet. No code was translated into another language for this metric.

#### P4 R18 obsolete Redis-cache check retirement

The current Query certification runner no longer writes legacy response
envelopes into Redis or compares those obsolete keys after business reads.
The two Shell functions, their evidence files, and the dedicated verifier
check are retired. `QueryEvidenceVerifier` now evaluates eleven retained
checks without the `legacy-cache.json` input. The existing contract version
remains `query-security-phase1/2`; the removed check is an intentional
verification-interface reduction with no remaining executable caller.
The historical twelve-check #194 PASS remains unchanged and source-scoped.

The runner still performs its actual Redis outage and compares PostgreSQL
business responses across baseline, outage and rebuild. Query HTTP tests
retain security and cache-non-use checks. The Python per-replica route matrix,
collector, and policy lifecycle still have active callers and are not
retired by this slice. R18 deployed business-read coverage and R19 two-replica
policy replacement therefore remain open for P4 integration.

#### P4 R22 deployed-report and capacity-wrapper retirement

`scripts/run-matching-deployed-certification.sh` had no active project caller.
Its sole command dependency was `scripts/run-matching-capacity-certification.sh`,
which also had no separate active caller. CI, Gradle, and the full-local phase
graph do not invoke either entry point. S5 retires both wrappers and their
separate CPU-affinity, Pod/image inventory and aggregate report checks rather
than translating them into Java or requiring their optional evidence format.

`./gradlew nativeTest` still runs the native CTest capacity benchmark and
integrity/replay checks. The benchmark binary and CMake target remain.
`run-matching-e2e-certification.sh` and the shared `matching-e2e.sh` functions
remain unchanged because existing fault-mode scenarios and their contracts
use them. Kubernetes/Jupiter still observes deployed Matching owner identity,
selected recovery, and terminal close. None of these tests now claims the
retired CPU pinning check, whole-fleet deployed report, production performance,
or full-topic catch-up. R22's abrupt process-crash recovery requirement is
still unresolved for final-source complete verification. Dated historical
benchmark and deployed-collector results remain unchanged and non-transferable.

After the R18 and R22 retirements the tracked worktree contains **121 Shell
files and 25,547 physical Shell lines**. The minimum S5 gates remain **51
files and 10,476 lines**. This change removes 2 Shell files and 312 lines
from the R18 checkpoint without creating replacement scripts. It does not
close P4, P5b, P6, or the full S5 acceptance gate.

#### P4 R22 obsolete Kafka broker-classification phase

`kafka-broker-failure-live` was the only active caller of
`scripts/run-matching-kafka-failure-check.sh`. That script stopped one and
then two Compose brokers, captured topic/configuration metadata, and invoked
the existing topic-profile validator. It did not publish or verify actual
business events through the broker interruption. The amended R22 disposition
retires this redundant three-state metadata classification run; it does not
replace the launcher with a Java translation.

The full-local phase graph now selects `kafka-profile-validation` directly
after Compose/topic setup. `compose-down-before-kubernetes` depends on that
validation, so actual broker/topic/producer configuration checks remain
fail-closed before the cluster transition. `OutboxCdcIntegrationTest` retains
RF1/RF3 broker outage, recovered publication, connector resume, source
checkpoint and crash-induced redelivery checks. Neither the static profile
check nor this CDC test establishes native Matching process-crash recovery.
The old broker-loss metadata PASS/reject/recovery report is intentionally
retired. Historical reports still represent their original source and scope.

Following this removal, the tracked worktree has **120 Shell files and
25,403 physical Shell lines**. The minimum S5 gates of 51 files and 10,476
lines are still unmet; P4/P5b/P6 and R22 abrupt process-crash proof remain
open. No new deployed recovery or performance claim follows from deletion.

Focused validation executed the retained `OutboxCdcIntegrationTest` for RF1
and RF3: two tests passed, with no failures, errors, or skips. The actual
full-local dry-run preserves the order Compose setup → Kafka profile
validation → Compose teardown → Kubernetes namespace creation. The existing
fresh-execution/skip-semantics contract, ShellCheck, and source/image
provenance contract in an isolated clean snapshot also passed. These checks
do not constitute a live Kubernetes Matching process-crash acceptance run.

#### P4 R22 retained abrupt-crash observation hardening

Keep the existing Shell Matching E2E runner for its distinct process-crash
boundary. `KubernetesMatchingRecovery` already owns Pod deletion/replacement;
converting the multi-mode Shell runner into another Java Kubernetes harness
would duplicate that ownership without proving more. The retained runner
now checks the actual kind worker role, original Pod UID, containerd ID and
running CRI process before sending `SIGKILL` to the exact matching task.
It also requires a disposable namespace owner and checks its UID/run ID
again immediately before the fault.
The replacement must retain the Pod UID/node/PV, use a new container ID,
increment its restart count, and report exit code 137 before it is accepted
as an abrupt process termination. The runner also rejects foreign helper
Pod collisions, deletes only its run-labelled helper, and returns a nonzero
exit status for a failed final recovery verdict or unproven helper cleanup.

The old `matching_e2e_report_is_valid` function was called only by its own
synthetic report-shape test, never by the runner. Both were removed rather
than ported to Java; the live runner now checks its own final status. Static
source-location assertions were retired from the Shell contract. The
offset-progress and invalid runtime-metrics checks still exercise the real
runner. No product code or JVM verification classes were added.

This script sends one Kafka batch before the crash and another after the
replacement becomes Ready. It proves **fresh post-crash traffic and bounded
offset progress**, not crash-induced redelivery of an uncommitted command,
whole-topic replay, or exactly-once effects for unrelated records. Final
R22 acceptance still needs a fresh source/run/image-bound deployed test.
The amended basic scope does not require a separately forced uncommitted
redelivery at the point of SIGKILL. The
focused Shell contract, `bash -n`, ShellCheck and diff checks pass, but these
are not live Kubernetes evidence. This slice leaves **113 tracked Shell
files / 23,665 physical lines**. S5's 51-file / 10,476-line minimums remain
unmet, as do P5b/P6 and source-aligned R22 acceptance.

#### P4 R22 Gradle-owned abrupt process recovery

`verifyKubernetes` already selects `RestingBuyKubernetesTest` for the complete
local scenario. That test owns a fresh Kubernetes run, image identities,
the private kind context, business evidence, and exact resource cleanup.
Its existing Matching recovery continues to delete a Pod and prove a new
owner, a completed cancel, and singular durable effects after a controlled
duplicate. The new R22 step uses the same run and the existing verified
Matching process signal path. It sends `SIGKILL` to the precise CRI task
after the R15 scenario ends. It requires the original Pod UID and node,
a new container ID, increased restart count, exit code 137, unchanged
PVC/PV, and a Ready, open owner with the completed cancel input offset.
The next existing public FIX order then checks business delivery after the
crash. The two faults use separate bounded verification intervals.

The standalone 15-Pod Shell E2E runner remains a manual diagnostic.
It has no active Gradle or CI caller. Running it as a second Gradle task
would lose the Jupiter scenario's private context and run ownership after
that test finishes. No second cluster, JVM business scenario, Kafka batch
publisher, or parallel orchestration was added. The Native CTest replay
checks and Jupiter's controlled duplicate retain their current owners.

The R22 core requirement is real process failure, recovered ownership,
bounded offset progress, and a successful new command. A dedicated test
that forces an uncommitted Kafka command to redeliver at the instant of
SIGKILL is not required by the amended basic verification scope. Neither
the Shell diagnostic nor this Gradle-owned scenario claims such an event.
The independent R20 CDC crash-induced redelivery requirement remains.
This R22 integration passes the focused Java contract but has **not** run
on a fresh source-aligned Kubernetes deployment. `verifyAllScope` continues
to block complete PASS until remaining S5 work and P6 acceptance finish.

#### P4 R20 Kubernetes Connect worker-loss diagnostic retirement

The original #156 worker-loss diagnostic required a dedicated Kubernetes
Connect two-worker scenario, including Pod deletion, task reassignment, a
fresh Account outbox transition and matching Kafka publication. Issue #202
expressly retires that separate orchestration claim. Its local command had
no current full-local or CI caller; only its private scenario, REST tunnel,
CLI and fixture tests remained. The dedicated seven Shell files and their
Java `connect` command/verifier/classes/test fixtures are removed together.
The original #156 report is historical evidence for the exact old source and
is not relabelled as new CDC or Kubernetes HA certification.

Keep `OutboxCdcIntegrationTest` as the real RF1/RF3 owner. It exercises
actual broker unavailability, connector pause/resume, source checkpoint,
worker process crash and crash-induced redelivery against the test
dependencies. It does **not** replace Kubernetes Connect Pod or task
reassignment coverage. `cdc-verifier.sh`, `run-risk-cdc-delivery-observer-check.sh`,
the retained CDC focused diagnostic, and `local-resilience.sh` still have
active callers and remain unchanged. The scoped CDC verifier fingerprint
no longer lists deleted Connect-only inputs; its runtime fingerprint and
fail-closed source checks remain in place.

After this retirement, the tracked worktree contains **113 Shell files and
24,166 physical Shell lines**. The 51-file/10,476-line minimum gates are
not met, and the full R16–R22/P5b/P6 acceptance gate remains unresolved.
No Kubernetes Connect HA or final-source deployed PASS follows from this
removal. The deleted Shell-specific tests have no surviving code contract;
their assertions were not translated into another language.

Focused validation of the cutover passed: the retained Java recovery verifier
suite and static analysis, both RF1/RF3 `OutboxCdcIntegrationTest` cases
(2/2, without skips), `manifestCheck`, the shared CDC payload verifier and
observer fixture contracts. The CDC source-signature and focused-diagnostic
contracts passed in isolated clean Git snapshots containing the full deletion.
They correctly rejected the incomplete dirty worktree while the Git index
still named removed Connect sources. No provenance bypass was introduced.

#### P4 R21 shared Query Redis outage and Pod-health verification

The separate `run-local-java-placement-serving-check.sh` owned a second Redis
outage, dedicated port-forward adapter, placement report generator, Java
validator and 22 report/probe fixtures. Last-caller review found no active
CI/Gradle/full-local use of that deployed runner; its remaining callers were
the placement-only Java test and two Query HTTP adapter tests. The old runner,
adapter, five Java placement-only classes, dedicated test and fixtures have
been retired together. The two HTTP tests were reviewed: the useful
credential/anonymous-health boundary is exercised at the **new** Query
observer seam; the independent 600-second wrapper-budget check was removed.

The retained `run-certification.sh` now owns R21 within its **existing**
Redis outage and restoration. Before mutation it captures both Ready Query
Pods, distinct nodes, immutable image identities, and the deployed liveness
probe configuration. It requires an observation window of at least 60 seconds
and no shorter than the actual liveness window, allowing up to 120 seconds.
During the observed zero-Ready-Redis window it retains authenticated
PostgreSQL business reads, then verifies both Pods' readiness, liveness and
operations-authenticated serving through direct Pod port forwards. It
requires identical Pod UID, node, image ID and restart count before the
outage, after its window, and following Redis restoration. A missing/unhealthy
Pod, failed probe, observed Redis recovery or changed identity rejects Query
certification. The existing cleanup restores Redis on any failure.

The newly scoped Shell contract checks negative restart, NotReady, failed
HTTP/body and Redis-presence cases. Existing Query HTTP tests retain the
operations credential, anonymous health, no-store and response schema checks.
The old independent placement-report JSON/schema and duplicated Pod-probe
fixtures are intentionally lost. The new raw observations are scoped to the
Query run and do not independently constitute a deployment PASS.

Current tracked worktree totals after this cut are **113 Shell files and
23,643 physical Shell lines**, plus four Ruby and 28 Python files. Neither
the 51-file nor the 10,476-line minimum has been reached. R18/R19 other
deployed requirements, R16/R17, R22 abrupt process crash, P5b and P6
final-source acceptance remain open.

#### P3 milestone Standards / Spec review

**Standards:** Review used `HEAD` (`3b340a6`) as the fixed point and compared
the complete working-tree diff. The independent Standards worker did not
finish, so the primary review checked repository workflow rules, the
bad-smell list, CI callers, and the affected interfaces directly. No new
production-service interface, second test framework, or duplicate Query
projection implementation was introduced. The shared SQL inputs and their
source fingerprints remain. Focused tests, source-aligned provenance,
workflow path resolution, and `git diff --check` passed. The `graphify`
command is not available on this host, so its update was not executed.

**Spec:** An independent review compared this diff with Issue #202 and P0.
It found one stale historical review status, which is now marked as an
earlier checkpoint. It found no confirmed executable requirement regression.
The selected live R11–R15 evidence and every intentional verification loss
are recorded above. The Java close guard matches the retained close facts.
This review closes the P3 ownership and old-runner cutover decisions, not
the fresh final-source S5 acceptance requirement. `verifyAllScope` remains
fail-closed for R11–R22 pending final integration and verification.

## P5b first integration and legacy-entry retirement

The first P5b group retires two root-level forwarding aliases:
`scripts/run-market-data-certification.sh` and
`scripts/run-query-service-certification.sh`. Each only executed its
existing `scripts/end-to-end/{market-data,query-service}/run-certification.sh`
target with unchanged arguments. Neither owned a check, fixture, report,
deployment, or cleanup operation. The canonical R16 and R18/R21 deployed
runners retain their source/run/image preflight, actual fault observations,
bounded restoration, and cleanup. No independent verification is lost; the
alternate command paths and their maintenance are intentionally retired.

The Market Data alias had one current operator caller in
`services/docs/platform/marketdata-projection-rebuild.md`. The Query alias
had current operator references in
`docs/verification/query-service-certification.md`,
`services/docs/platform/query-service-rebuild.md`, and twice in
`services/docs/query-service/certification-integration.md`.
All five references now use the canonical entries. Neither alias had a
Gradle, hosted CI, executable script, or fixture caller. The frozen S0
inventory is historical and remains unchanged.

### Retained R11–R22 ownership and execution boundary

| Requirement | Authoritative behavior owner | Actual Gradle, CI, and operator selection | Still missing for full S5 |
| --- | --- | --- | --- |
| R11 | `KubernetesCriticalDelivery` in `RestingBuyKubernetesTest` | `verifyAll` selects the resting-buy `verifyKubernetes` task; no hosted live CI; operator uses the same Gradle Kubernetes scenario. | Fresh final-source deployed failure/recovery evidence. |
| R12 | `KubernetesGatewayAdmission` and `KubernetesTradingClose` in the same scenario; Gateway service policy tests | `verifyKubernetes` plus ordinary Java `test`; CI Java runs service tests, not deployed Close. | Fresh deployed terminal Close acceptance. |
| R13 | `RestingBuyKubernetesTest` public FIX and durable chain | `verifyKubernetes`; Java CI only component tests. | Fresh deployed business-chain acceptance. |
| R14 | `KubernetesGatewayRecovery` in the resting-buy scenario; Gateway WAL/session tests | `verifyKubernetes` and Gateway `certificationTest`; Java CI runs the latter, not deployed recovery. | Fresh deployed reconnect/retry acceptance. |
| R15 | `KubernetesMatchingRecovery` in the resting-buy scenario; native replay/inbox tests | `verifyKubernetes`, `nativeTest`, and component suites; Native CI invokes its own CTest gate. | Fresh deployed cancel/replay acceptance. |
| R16 | `KubernetesMarketDataRebuild` in `RestingBuyKubernetesTest`, reusing `MarketDataEvidenceVerifier`; retained operator `end-to-end/market-data/run-certification.sh` | `verifyAll` selects the deployed R16 path through `verifyKubernetes`; hosted CI executes service and evidence tests, not live R16. The canonical operator Shell path remains available. | Execute and accept fresh final-source Redis outage, projection replay, repair, and seven-check public-snapshot evidence in P6. |
| R17 | `KubernetesMarketDataStreamer` in the same run, reusing `MarketDataSnapshotRecoveryObserver`; retained operator `end-to-end/market-data/run-streamer-recovery-certification.sh` | `verifyAll` selects the deployed R17 path through `verifyKubernetes`; hosted CI executes the streamer lifecycle contract, not live R17. The canonical operator Shell path remains available. | Execute and accept fresh final-source public gRPC disconnect, Recreate replacement, and resubscription in P6. |
| R18 | `end-to-end/query-service/run-certification.sh`, `QueryEvidenceVerifier`, Query HTTP/JDBC suites, and partial `KubernetesQueryBusinessRead` in `RestingBuyKubernetesTest` | `verifyAll` selects an actual run-owned FIX Order → Query PostgreSQL → authenticated HTTP read before, during and after R16's Redis outage. Hosted CI runs component checks, not this live path. The canonical Shell runner remains the full operator owner. | Add a real public FIX execution-backed cross, nonempty Executions, Query zero-Pod active isolation, independently authorized bounded Query reset/replay and full evidence verdict. Execute source-aligned live acceptance in P6. |
| R19 | `KubernetesQueryPolicyReplacement` in the resting-buy Jupiter scenario for a bounded actual Query policy replacement; the original `run-query-security-lifecycle.sh` / `security-lifecycle.py` and Query authorization tests still own the broader Lab matrix | Gradle `verifyKubernetes` now selects a two-generation Query Secret replacement, old task fence and both new Pods' effective revocation probes; the focused Lab remains separately operator-selected. Neither has a fresh final-source P6 live result. | Complete old keep-alive/direct-path Block evidence, original C/Y/D matrix and Account events published during the stop with bounded source catch-up; then perform fresh source-aligned live acceptance before retiring the Lab. |
| R20 | `OutboxCdcIntegrationTest` for broker/connector/worker crash and exact redelivery; selected PostgreSQL and Redis faults remain with R11/R16 | `verifyDependencies` → `verifyCdc`; CDC CI calls `verifyCdc`. `run-local-resilience-dependencies.sh` remains a distinct focused operator diagnostic. | Fresh final-source dependency acceptance; do not restore retired Kubernetes Connect-only claims. |
| R21 | `KubernetesQueryHealth` observes both Query Pods during the R16 Redis outage in `RestingBuyKubernetesTest`; retained canonical Query operator runner and Query HTTP tests | `verifyAll` now selects the R21 deployed observation through the existing `verifyKubernetes` owner; hosted CI executes HTTP/component tests, not live R21. The canonical Query Shell runner remains an R18/R21 operator entry. | Execute and accept fresh final-source Query health, startup-policy authentication, Pod identity and zero-Redis serving in P6; R18 business-data replay remains separate. |
| R22 | `nativeTest` CTest integrity/replay; `RestingBuyKubernetesTest` real Matching SIGKILL; separate manual E2E diagnostic | `verifyAll` selects `nativeTest` and resting-buy `verifyKubernetes`; Native CI runs CTest; the retained Shell E2E runner is operator-only. | Fresh final-source process-crash/recovery evidence; no inferred crash-induced uncommitted redelivery. |

The old 62-phase aggregate still has real operator references and shared
provenance/phase-graph consumers. Its removal is blocked until R18–R19
owners are integrated and the deployed R16–R17/R21 path is accepted with fresh
source-aligned evidence. Deleting it now would leave retained checks unverified.
`verifyAllScope` continues to block all R11–R22 pending fresh acceptance.
This slice neither creates a second orchestration system nor changes the
existing Gradle task graph. P6 must execute the final complete-local source.

Focused canonical runner syntax/help and tracked last-caller checks passed.
`staticAnalysis` completed successfully with cached tasks; the complete
Gradle dry-run selected existing owners, and actual `verifyAllScope` rejected
the unresolved requirements as intended. These are not deployment results.
The tracked Shell inventory moves from **113 files / 23,665 lines** to
**111 files / 23,655 lines**. Both 51-file / 10,476-line minimums remain
unmet. Python/Ruby retirement, aggregate lifecycle cutover, and P6 remain
open.

## P5b R16–R17 Gradle owner integration

The selected `resting-buy` `verifyKubernetes` run now includes R16 and R17.
`KubernetesMarketData` reuses the current `VerificationRun` namespace, private
Kubernetes context, build-input receipt, image identity checks, evidence path,
diagnostics, and exact cleanup owner. The same Gradle image chain builds and
imports `market-data-projection` and `marketdata-streamer` images. The selected
profile now includes Redis, Market Data services, and projection migration.
The runtime source fingerprint covers both Market Data services.
The R16 preflight also checks the retained fifteen-partition, three-replica
`marketdata.events` topic and its required retention, cleanup, and ISR policy.

R16 uses the existing public gRPC snapshot observer and seven-check evidence
verifier. It observes a baseline replay, stops Redis, repeats the replay, and
requires durable pending Redis repair. It then restores Redis, confirms the
repaired snapshot, removes the temporary projection operator API, and confirms
the original projection replica count. It captures the existing critical
consumer state fields before and after the replay. Only then can its seven-check
verdict report PASS.

R17 re-enables the projection replay API inside the same run. It requires the
run-owned Recreate Deployment, a locked template image, and one Ready owner.
It observes the original public gRPC subscription and snapshot. It then
restarts the streamer, observes removal of the old Pod, and verifies the new
Pod identity. The same Java observer reconnects through the original loopback
port and receives a second complete snapshot. The run restores the temporary
operator API before the outer Jupiter scenario can succeed. The retained R17
Shell runner also now keeps failed-restoration flags and prevents a final EXIT
cleanup from invalidating a published PASS verdict. A failure replaces any
existing verdict atomically with FAIL.

These implementations are selected in Gradle, but **not yet live accepted**.
The focused Java and evidence-verifier unit tests, `manifestCheck`,
`staticAnalysis`, and R17 Shell contract passed. The rendered `resting-buy`
profile fits the declared 38 GiB reference budget. These checks do not prove
runtime Redis repair or gRPC resubscription. P6 must execute the new source
and inspect actual run-owned evidence, restoration, and image identities.
`verifyAllScope` must remain blocked. The legacy operator scripts and aggregate
are not yet safe to retire. The Shell inventory remains **111 files** and is
now **23,666 lines**. The issue's reduction minimums remain unmet.

## P5b R21 Query Gradle observation integration

The existing `resting-buy` `VerificationRun` now builds and loads
`query-service`, includes its canonical two-replica Deployment, ConfigMap,
Service and Flyway Job, and fingerprints its runtime source. The existing
run-owned Kubernetes resource lifecycle provisions a fresh startup-only Query
Secret with a current-account reader and separate operations Principal;
the Secret contains credential SHA-256 verifiers, not plaintext Bearer tokens.
No private operator fixture, retained namespace, independent policy approval
database, or new cluster manager was adopted.

`KubernetesQueryHealth` reuses R16's **one real Redis outage** instead of
starting another one. It requires two Ready Query Pods on distinct workers,
with stable Pod UIDs, node names, image IDs and restart counts.
It checks the run image against the Deployment template and Pod specifications.
Each stage also checks node/CRI image contents against the run's image receipt.
It checks the declared readiness and liveness probes.
It observes the configured liveness window (60–120 seconds).
Redis must have zero Ready replicas before and after this window.
Each concrete Pod must serve unauthenticated health probes and the authenticated
PostgreSQL-backed operations freshness endpoint. The baseline also rejects
anonymous freshness requests and an account reader's attempt to use operations
authority. It checks the same Pod identities and serving after Redis restoration.
Run-owned evidence saves observed Kubernetes identities, verified image
contents, actual health/freshness response bodies and HTTP status codes
without persisting either Bearer credential.
The existing Market Data and outer `VerificationRun` lifecycle remain the
fail-closed Redis-restoration and namespace-cleanup owners.

This is **R21 selection, not live acceptance**. The new `query-health`
evidence is produced only by a future actual deployed run; no R21 runtime
observation or image build was executed in this P5b slice. Java module tests,
`manifestCheck`, `staticAnalysis`, rendered resource budget and
`verifyAll --dry-run` selection succeeded. Actual two-Pod startup, policy
loading, Redis loss and recovery, host memory pressure, and HTTP probing
remain unverified until P6. The original Query operator runner is retained
because R18's executed FIX-to-Kafka-to-Query business evidence and replay
are not integrated, and R19 still requires real policy generation replacement.
The shared R18/R21 canonical Shell runner and R19 Lab cannot be retired
merely because the R21 Gradle path is selected. The Shell count stays
**111 files / 23,666 physical lines** and both S5 reduction minimums remain
unmet. `verifyAllScope` remains intentionally blocked.

## P5b R18 authenticated business-read slice

`KubernetesQueryBusinessRead` uses the actual Order ID and Account ID
from the existing public FIX admission in `RestingBuyKubernetesTest`.
It does not create a second FIX client, service deployment, or fixture owner.
The verifier requires this Order, Account summary, and Market Reference
to exist in the run-owned Query PostgreSQL projection.
It then reads all four public business routes with the run's reader Bearer token.
It reads source freshness with the separate operations Bearer token.
The Order must identify its original Account and instrument and retain a source event.
The Order must reach the `CANCELED` state before the baseline.
This is the state of the existing R15 public FIX cancellation in Query.
Freshness must include recorded READY checkpoints for both Kafka topics.

The verifier saves the actual response bodies for the baseline, Redis outage,
and Redis restoration phases. It compares stable business data across these phases.
An HTTP failure saves its status and a bounded, redacted response excerpt.
It ignores response timestamps that do not define business identity.
The same `KubernetesMarketDataRebuild` Redis mutation is the single fault owner.
The existing R21 checks still own both Query Pods' liveness and runtime image evidence.
The existing `VerificationRun` still owns namespace teardown and failure diagnostics.

This slice does **not** assert that the selected Order has a fill.
It does not claim a nonempty Executions result or a completed Query replay.
It does not cover the Query zero-Pod active-processing isolation test.
The canonical R18 runner retains these contracts and its operator last callers.
R19 effective revocation and two-replica policy replacement remain separate.
The new Gradle path is selected but has no fresh deployed evidence.
Do not report a complete R18 PASS or retire the canonical Shell runner.
Keep `verifyAllScope` blocked until the remaining owners pass live acceptance.

## P5b existing Gradle operator-entry retirement

Four Shell files only forwarded calls to existing Java Gradle tests.
The retired entries are `scripts/test-cdc-verifier.sh`,
`scripts/check-flyway-query-plans.sh`,
`scripts/verify-postgres-live-certification.sh`, and
`scripts/run-quickfix-live-certification.sh`.
They did not own a business assertion, fixture, deployment, or cleanup.
The tracked caller review found documentation references, not CI or
another executable caller. Their documented commands now invoke Gradle directly.

The CDC assertion owner remains `CdcPublicationCommandsTest`.
`PostgresLiveTest` still checks the external read-only PostgreSQL contract.
`PostgresQueryPlansTest` still checks the selected service's indexes.
`QuickFixLiveCertificationTest` still validates its required environment
and executes the real external FIX session. The Shell-only argument and help
interfaces are intentionally retired. The required environment variables
and the Java tests remain unchanged.
The documented external FIX command retains `--no-daemon` to avoid
reusing a Gradle daemon across credential-bearing certification invocations.

This removal deletes four Shell files and 84 physical Shell lines.
The tracked totals change from 111 files / 23,666 lines to
107 files / 23,582 lines. The 51-file and 10,476-line gates remain unmet.
The remaining Query R18/R19 operator flows still consume Python.
The resource-budget and hard-reset contracts still consume Ruby.
Do not claim final Python/Ruby removal or complete S5 acceptance.
The canonical R18/R19 runners and `verifyAllScope` remain unchanged.

Two unselected test doubles also have no executable last caller:
`scripts/testdata/recovery-runners/command.rb` and
`scripts/testdata/recovery-runners/http-fixture.py`.
They simulated historical Kubernetes, Kafka, and HTTP commands.
No current CI, Gradle task, or tracked test executes either fixture.
Delete these test doubles instead of maintaining a simulated framework.
Remove their unused CI path trigger. No current assertion is retired.
The frozen S0 inventory remains historical.

This deletes 199 Ruby lines and 29 Python lines.
Python changes from 27 files / 4,159 lines to 26 files / 4,130 lines.
Ruby changes from four files / 515 lines to three files / 316 lines.
The remaining Python/Ruby code is still active or protects independent
credential, rollout, cleanup, or capacity behavior. Review and retire it
only when those responsibilities have an owner or an approved disposition.

## P5b obsolete test-shape retirement

Retire `scripts/end-to-end/query-service/tests/execution-fixture-contract.sh`.
It matched literal Shell and Java source text rather than submitting a FIX order.
Its isolated FIX port-forward smoke check overlapped the selected
`shared-interface-contract.sh`, which retains failed-cleanup and retry guards.
This unselected test had no current executable caller. The real R18
`run-certification.sh` and `lib/execution-fixture.sh` remain unchanged.
The intentionally lost check is the old fixture's exact source order and
its synthetic log-directory creation assertion. It proves no R18 live PASS.

Retire two `scripts/testdata/local-certification/fleet-*-command.txt`
golden files. Remove exact command-array snapshots from the selected
`test-local-certification-workloads.sh` contract. Keep semantic positive
checks for the selected namespace, shared-node mode, and resolved image
argument in both registry and kind-load modes. Keep the negative case:
an unresolved image must fail before the live fleet verifier is invoked.
The intentionally lost checks pinned exact argument order and file layouts.
The live verifier remains unchanged.

Remove the Ruby source-expression matcher for Gradle task registrations
from `critical-consumers/tests/admission-contract.sh`. Keep the actual
rendered-manifest, admission, and fail-closed contract cases. Current
QuickFIX live Gradle tasks still configure untracked execution. This
retirement loses only independent regex checks of their source layout;
it does not establish live FIX acceptance or change the tasks.

These retirements remove one tracked Shell file, two golden-text fixtures,
and embedded Ruby source matching. They do not remove any `.py` or `.rb`
file. Tracked Shell totals change from 107 files / 23,582 lines to
106 files / 23,507 physical lines. Python remains 26 files / 4,130 lines.
Ruby remains three files / 316 lines. The 51-file / 10,476-line Shell
minimum remains unmet. R18/R19 and the full S5/P6 acceptance remain open.

## P5b idle critical-consumer restart retirement

Retire `scripts/run-critical-consumer-restart-certification.sh` and its
standalone operator runbook `docs/verification/critical-consumer-restart-certification.md`.
The runner had no current CI, Gradle, test, or other executable caller.
The runbook and `docs/README.md` were its remaining operator references.
The S5 P0 decision retains one actual PostgreSQL failure and recovered
business delivery through `KubernetesCriticalDelivery` and
`RestingBuyKubernetesTest`. The existing Persistence, Account, and QuickFIX
consumer restart tests retain durable progress and quarantine restoration.
`OutboxCdcIntegrationTest` separately retains actual broker failure and
CDC worker recovery. No new verification code replaces the old runner.

The retired runner required an already populated disposable namespace.
It successively replaced Account, Persistence, and QuickFIX Pods, then a
PostgreSQL Pod and one Kafka broker Pod while no traffic was admitted.
It compared durable consumer progress and Kafka offsets after each restart.
That combined no-traffic Kubernetes restart certification is intentionally
lost. At this retirement checkpoint, the retained service tests did not prove
Kubernetes Pod replacement; the bounded replacement added below restores a
different, narrower deployed observation.
The retained R11 test does not prove an idle Kafka broker replacement.
Do not transfer the retired runner's PASS or claim equivalent coverage.
The shared `local-common.sh` and `local-kind.sh` libraries have other callers
and remain unchanged. Historical S0 inventory and prior reports remain
unaltered. No Kubernetes deployment or fault was executed in this slice.

This removes one Shell file and 360 physical Shell lines. Tracked Shell
totals change from 106 files / 23,507 lines to 105 files / 23,147 lines.
Both minimum reduction gates remain unmet. R18/R19 and final P6 live
acceptance remain outstanding.

## P5b one-Pod durable Consumer restart and legacy fixture retirement

The existing `RestingBuyKubernetesTest` now selects one real Persistence Pod
replacement **after** it observes the original Matching recovery, duplicate
delivery and real Matching process restart, but **before** its next public FIX
order. The retained source/run/image-bound Kubernetes client and ephemeral
namespace own the fault and cleanup; no additional deployment or Shell
orchestrator is introduced. The observer requires two Ready Persistence
replicas and an owned, current Deployment/ReplicaSet. It deletes exactly one
selected Pod, waits for a new Ready UID, and requires the other replica and
Deployment UID to remain unchanged. The pre- and post-replacement image
content is checked against the same run lock. A bounded local port-forward
reads the **new Pod's** `/internal/critical-consumer-status` and confirms
its in-memory next positions match PostgreSQL's existing nonempty durable
`last_processed_offset + 1` positions. PostgreSQL progress remains unchanged
through this no-new-traffic replacement. The next existing business-order
scenario still checks actual downstream delivery; it does not prove that
the particular replacement Pod consumed that order.

`KubernetesConsumerRestartTest` tests rejection of stale Pod UIDs, wrong
run/image identity, changed ReplicaSet, missing next offsets and quarantine.
These tests do not execute an actual Kubernetes restart. There is no fresh
source-aligned live PASS until P6. This new bounded requirement does **not**
restore the old simultaneous Account/Persistence/Gateway restart, idle
PostgreSQL replacement, idle Kafka broker replacement, or all-partition
Kafka end-offset snapshot matrix. Those remain intentional verification
losses; the old operator script and its runbook remain retired.

Separately, the unselected synthetic scripts
`scripts/test-local-certification-job-supervision.sh` (173 lines) and
`scripts/test-local-kind-image-cache-preflight.sh` (143 lines) had no CI,
Gradle, executable, or active operator caller. They are deleted without
porting their fixture/source-layout assertions. The former retires exact
timeout literals, synthetic Flyway submit-before-wait ordering, failed
topic-provisioning/open-barrier stubs and old subshell cleanup simulation;
the authoritative local runner still handles these operations, while
Gradle `verifyKubernetes`, `manifestCheck`, and selected resource contracts
own the retained basic behavior. The latter was the **only** consumer of
`simplematch_kind_image_cache_preflight` and its two private timeout
helpers. That dormant implementation (183 Shell lines) is removed from
`scripts/lib/local-resilience.sh`. The active CDC/log-redaction, dependency
recovery and verifier helpers in that library are preserved. The retired
image-cache fixtures' node mismatch, CRI probe error and digest negative
claims are not new S5 acceptance; run-owned `KubernetesImages` and
`KubernetesWorkloadImages` check actual local image content instead.

Tracked Shell totals decrease from **105 files / 23,147 physical lines**
to **103 files / 22,648 physical lines**. Python remains 26 files /
4,130 lines and Ruby 3 files / 316 lines. The 51-file / 10,476-line
minimum gates, R18/R19 integration and P6 acceptance remain incomplete.

## P5b RM-1 legacy combined restart/replay operator retirement

Retire `scripts/run-risk-matching-restart-replay-e2e.sh` (508 physical Shell
lines), its sole-use `deploy/k8s/verification/risk-matching-replay-verifier-job.yaml`
(94 YAML lines), and its 168-line dedicated operator runbook. The Shell runner
is not selected by CI, Gradle, or another executable entry. Its remaining
consumer was a manual operator runbook, linked by the repository README,
verification index, operation manual and RM-1 accepted-command runbook.
Those active links now describe this retirement instead of presenting an
unselectable completion gate. The frozen S0 inventory and baseline stay intact.
The older S4 disposition reflects the earlier decision to keep this operator
at that checkpoint; the amended S5 decision supersedes it.

Keep the real RM-1 Risk-to-`matching.commands` Jupiter deployment scenario,
the Risk application's synchronous equivalent-command replay and durable
single-outbox tests, the typed `RiskMatchingE2eVerifierMain` and shared Java
verifier tests, and `OutboxCdcIntegrationTest` broker/Connect failure and
recovered publication. These retain independent core business and CDC
assertions. They are **not** equivalent to the retired combined scenario.
The obsolete operator used a previous passing baseline and a locally mutable
verifier image. It replaced **all** Risk and Kafka Connect Pod UIDs, required
the connector and tasks to return `RUNNING`, checked all 15
`matching.commands` partition end offsets remained unchanged through the
restart, then replayed the same command and demanded synchronous terminal
`ACCEPTED`, identical durable Admission/outbox bytes and no appended
Kafka record. No currently selected single owner re-proves this complete
no-new-traffic Pod replacement/replay sequence. This is an intentional loss,
not a transfer of its PASS to `verifyKubernetes`, the Java service tests,
or CDC integration. Do not imply that historical RM-1/#126 acceptance is
newly established by this retirement.

No replacement test framework, relocated Shell script, or new Java test is
introduced. Real credential, namespace/run/image, resource, failure cleanup,
Query R18/R19, and destructive fault-injection negatives continue under
their existing independent owners. This slice changes no live Kubernetes
resource and does not perform P6 acceptance. `verifyAllScope` remains
fail-closed for the outstanding deployed requirements.

The dedicated replay-only `ReplayEvidenceWriter`, its verdict-shape JUnit
test, and the now-unselected verifier `--mode REPLAY` branch are also
retired. The existing command-topic verifier executes its unchanged
submission/Kafka assertions, while `VerifierArguments` explicitly rejects
the retired `--mode` option instead of silently treating it as an initial
run. Preserve the unrelated Risk application equivalent-replay tests.
The obsolete `ADMISSION_REPLAY` verifier failure codes are removed;
no active manifest or Gradle task consumes them. The legacy REPLAY verdict
schema is intentionally no longer generated, not reclassified as PASS.

Tracked Shell totals decrease from **103 files / 22,648 physical lines** to
**102 files / 22,140 physical lines**. Python remains **26 files / 4,130
lines** and Ruby remains **3 files / 316 lines**. The minimum
**51-file / 10,476-line** Shell gate, Python/Ruby retirement, remaining
R16/R17 deployed live acceptance, R18/R19 remaining integration,
and final P6 run are still open.

## P4 R19 bounded deployed Query policy replacement

`RestingBuyKubernetesTest` now selects a bounded Query policy replacement
**after** its existing public FIX, Redis outage, Market Data replay, and streamer
recovery have completed. The existing `VerificationRun` continues to own the
immutable source/image receipts, namespace, diagnostics and exact teardown.
This change introduces no second kind cluster or scripting framework.

`KubernetesQueryPolicyReplacement` captures the two original Ready Query Pod
UIDs, nodes, exact CRI container IDs and selected image. Before each policy
activation it scales only the run-owned Query Deployment to zero. It requires
zero Kubernetes Query Pods and verifies the previous generation's container IDs,
containerd tasks and original Linux PID/start identities are gone within a strict
20-second bound. It also inspects running Query CRI tasks across all three
run-validated worker nodes, not just the two originally serving Pods.
Only after that fence does it replace the run-owned immutable Query Secret,
write a new policy-generation annotation on the Deployment template and start
two replicas. The observer requires new Pod UIDs on separate workers,
verifies each Pod → ReplicaSet → current Deployment ownership chain and
per-Pod policy annotations, and checks the actual new image content with
`KubernetesWorkloadImages`.

The existing `KubernetesQueryCredentials` now produces two fresh generations
with stable Principal IDs and disjoint credential verifiers. Version 2 removes
the original reader's Account grant while keeping the Principal active,
and adds a separately credentialed Account reader that keeps its grant.
Version 3 disables the original Principal while retaining the allowed reader.
This positive read is necessary to distinguish a revoked grant's 404 from
a missing or unserved business Order. Each new Query Pod must show the expected
policy version, reject all previously issued Bearer credentials with HTTP 401,
reject the version-2 revoked Account read with HTTP 404, and accept the
current independent operations credential and retained business reader.
The disabled reader's current token is rejected in version 3, without
removing the surviving Account grant. No credential or PostgreSQL DSN is
written to evidence. The older policy is never restored after a failed
activation; the outer owned-run cleanup remains authoritative.

At the original bounded R19 checkpoint, this was a narrower **Kubernetes
policy-generation and revocation observer**, not the original R19 Local Lab.
It uses the current run's
Account reader and operations Principal, not the Lab's synthetic C/Y/D
multi-Account fixture. It does **not** yet reproduce the old generation's
existing keep-alive/direct-path Block matrix or publish new Account events
while Query is stopped and prove bounded source catch-up. The focused Lab's
Python runner, credential fixtures, safety negatives and documented entry
therefore **remain required**; no Shell/Python deletion is justified by this
partial handoff. Unit tests, static checks and task selection do not establish
real two-Pod replacement. Both this new selected Jupiter observation and the
Lab still need a fresh runtime result. Do not mark R19, P6, or
`verifyAllScope` PASS; the tracked Shell/Python/Ruby counts are unchanged
by this slice.

## P4 R18/R19 source-integrated follow-up (focused deployed r2 PASS)

The selected RestingBuyKubernetesTest now includes R18 live-business
owners. KubernetesFixCredentials grants only two explicitly selected,
run-owned Accounts. KubernetesQueryExecution submits a real public FIX BUY
and SELL through the existing Gateway session. It checks Risk admission,
actual Matching Kafka events, filled Persistence orders, Account reservations
and limit state, delivered FIX intents, and nonempty authenticated Query
Executions. The FIX session retains one sequence store across the original
order, the cross, IOC, and later delayed order. The delayed order remains
part of R11-R15. It is submitted after the cross so its resting BUY
cannot preempt the SELL intended for R18.

KubernetesQueryActiveProcessing submits an actual public IOC (TIF=3)
while Query has zero Pods. The shared KubernetesQueryStopFence checks
old Pod UIDs, CRI container IDs, worker IDs, PID start identities,
and the absence of running tasks on all three workers within 20 seconds.
Risk, Matching, Persistence, Account, and FIX assertions must complete
before Query is restored. The delayed order and original 15 Matching
close-barrier assertions remain selected. The close observer now
preserves Account utilization from an earlier filled BUY. A valid fill
must not be mistaken for zero utilized notional.

KubernetesQueryReplay captures actual Kafka earliest and end offsets
for all 15 partitions of matching.events and account.lifecycle.
It uses a separate temporary Query operator Secret and proves that
reader credentials cannot reset the Query-owned projections. It
clears rebuildable PostgreSQL business rows, resets both stopped
Query Kafka consumer groups to captured earliest offsets, and requires
the restored consumers to reach the captured end offsets. It checks
durable projection checkpoints and a normalized authenticated Query
business snapshot, including nonempty R18 Executions. The operator
environment is removed and two original-policy Query Pods are
restored before R19 policy replacement. The temporary Secret is
deleted only after checking its run owner.

R19 V1-to-V2-to-V3 policy replacement now selects transport and source
catch-up. KubernetesQueryTransport first proves both original Query
replicas serve repeated HTTP/1.1 requests on the same keepalive
connection and respond by direct Pod IP. After zero Pod and physical
task fencing it attempts both paths again; stopping CRI tasks alone
is not counted as HTTP Block. During each of the V2 and V3 stopped windows,
KubernetesPausedAccountCatchup publishes two fresh, explicitly synthetic
protobuf Account lifecycle events to real Kafka with broker ACK,
partition, offset and payload digest. Query checkpoints must not
advance while stopped. After the two new Ready Pods start, it requires
the exact inbox event IDs, offsets, SHA-256 digests, Account read model,
and READY checkpoints to reach the captured 15-partition Kafka end
boundary within 120 seconds. This fixture is not represented as an
Account Authority outbox publication. V2/V3 revoked-token and
retained-reader checks remain selected.

The earlier source-only checkpoint passed :tools:kubernetes-tests:test,
manifestCheck and staticAnalysis (78 Jupiter tests across 31 suites),
but had no live result because the canonical kind runtime was unavailable.
That checkpoint has now been superseded for the **selected focused live
scenario only** by
`out/verification/issue202-r19-five-principal-native-20261105-r2/summary.json`:
run `d9077fe9-52d5-4535-98ad-c39db679b08e` reports assertions,
diagnostics and cleanup **PASS**. Its
`query-policy/v1-five-principal-matrix.json`,
`v2-five-principal-matrix.json` and `v3-five-principal-matrix.json`
each record `complete=true`, 140 observed HTTP cells across two distinct
Query Pod UIDs (70 cells per Pod); **420/420 selected live cells passed**.
The source-backed fixtures and bounded replacement evidence are under
`query-policy/matrix-source-facts.json`, `v2-transport-block.json`,
`v3-transport-block.json`, `account-catchup-v2/caught-up.json` and
`account-catchup-v3/caught-up.json` in the same r2 run directory.
The selected matrix checks real FIX-derived Order parents, execution
presence, Account ownership and Query HTTP responses. At the recorded
r2 source revision its Account reserved-notional comparison used the
Query read model as its expected value; that historical r2 field only
proved projection-to-HTTP consistency. The subsequent verification
change instead resolves each Query source event ID to the durable
Account Authority outbox and derives its expected amount from the
original lifecycle protobuf payload. This distinguishes the Account
event amount from the Query read model, but does not equate a
single-reservation event amount with the aggregate Account limit ledger
or independently prove that the selected event is the latest across
all Account reservations. It also does not certify the complete
Account Authority publication pipeline. This follow-up needs fresh executable-source evidence; the
historical r2 PASS does not certify the modified verifier.

The earlier
`out/verification/issue202-r19-five-principal-native-20261105-r1/summary.json`
remains **FAIL** (PostgreSQL observation timeout), with a separately
observed Risk admission-journal optimistic version conflict in its
diagnostics; the Risk CAS cause and retry behavior remain unresolved.
The successful independent r2 run does not relabel or repair r1.
V2/V3 stopped-window Account lifecycle publications were explicitly
synthetic direct Kafka inputs with broker acknowledgments and durable
Query catch-up. They do **not** establish the Account Authority outbox
publication path, its atomicity or end-to-end authoritative delivery.

This focused Jupiter PASS is **not** a complete-local certification,
an R19 Python Lab retirement decision, or Issue #202 S5 P5b/P6 PASS.
The full S5 acceptance, remaining required owners, last-consumer review
and final complete-local run remain open. Keep the old R18 operator,
R19 Python Lab and active documentation until their retirement is
independently justified. This change retires no Shell/Python/Ruby files:
tracked Shell remains **102 files / 22,140 physical lines** against the
required **51 files / 10,476 lines** limits (Python **26**, Ruby **3**).

### 2026-11-06 selected live attempt after capacity-preflight removal

The later focused attempt
`out/verification/issue202-r19-no-capacity-20261106-r3/summary.json`
used run `163e951d-4204-4a67-bd48-1f75dff57b37`. Its Gradle
`kubernetesBuildPreflight`, source-bound image build/import, migrations,
platform startup and public FIX submission executed without a capacity
threshold gate. The Jupiter `RestingBuyKubernetesTest` stopped at
`RestingBuyKubernetesTest.java:90`: the PostgreSQL Gateway-delivery
observation did not reach `SENT` within its bounded wait. The result
remains **FAIL** with `assertions=FAIL`, `diagnostics=PASS` and
`cleanup=PASS`. The run-owned Kubernetes namespace was cleaned up.
Risk diagnostics recorded an `admission journal optimistic version
conflict` at `JdbcAdmissionJournalRepository.java:125`, the same
failure signature previously seen in r1; neither the cause nor a
production-level correction is established by these failed attempts.
The FIX receipt reflected a pending `SYSTEM_ERROR` outcome rather
than an independently proven business delivery. R18/R19's new
Authority-outbox Account oracle and five-Principal V1/V2/V3 matrix
were **not reached** in this failed run. This historical r3 attempt
also precedes the final deletion of informational preflight budgeting
from executable source; it must not certify that subsequent source.

The owner has since removed capacity budgeting entirely from the
selected Jupiter preflight (including nonblocking Ruby reporting).
Focused offline validation and a fresh selected Live run remain separate
from the historical r2 PASS, and S5 P5b/P6 remain incomplete.

### Risk journal concurrent-finalization correction

`OrderAdmissionApplicationServiceTransactionTest` now uses two real
PostgreSQL transactions for the same pending command. Both read version
zero before attempting CAS. The original code failed with the same
`admission journal optimistic version conflict` seen in r1 and r3.

The correction keeps the versioned update and the journal/Outbox local
transaction. Only an optimistic-version failure starts a fresh read
after rollback. The caller receives the previously committed terminal
result when another finalizer completed the same command. A missing or
still-pending journal row remains a failure. The regression also
requires exactly one Outbox event and journal version one. The
concurrent test passed five repetitions after the correction.

The production identity of the competing caller in r1/r3 is not
established. The new source-bound selected Live result below verifies
the correction. Neither the earlier r2 PASS nor the failed r3 run
certifies the correction or completes S5 P5b/P6.

### 2026-11-06 Risk correction: selected Kubernetes Live PASS

Commit `cdab22d2` passed the current selected `verifyKubernetes`
`resting-buy` run. Its new evidence directory is
`out/verification/issue202-risk-cas-fixed-20261106-r1/`.
Run `dde70b10-bcd0-4aef-bea3-b951339b68a2` reports
`status=PASS`, `assertions=PASS`, `diagnostics=PASS` and
`cleanup=PASS` in `summary.json`. Gradle reports `BUILD SUCCESSFUL`.
The run-owned namespace was removed. The public FIX admission and
Gateway delivery passed the former Risk CAS failure point without
weakening their assertions or extending timeouts.

`query-policy/matrix-source-facts.json` names the
`account-service durable outbox protobuf` as the Account money oracle.
Each of the V1, V2 and V3 five-principal matrix evidence files records
`complete=true` and `verifiedCells=140`. The selected run therefore
completed 420 observed HTTP cells using real FIX source data.
The same run recorded real Query Kafka replay and two stopped-window
transport and Account catch-up checks. The V2 and V3 Account Kafka
events remain explicitly synthetic fixtures. They do not establish
Account Authority outbox publication end to end. The single-event
money oracle does not establish aggregate Account ledger correctness.

This is **selected Jupiter Live PASS**, not complete Issue #202 S5
acceptance. P5b retirements and P6 final complete-local verification
remain open. Tracked Shell remains **102 files / 22,140 physical lines**
against the **51 files / 10,476 lines** acceptance limits.

### 2026-11-06 P5b: coherent operator and aggregate retirement

The next P5b source change starts from `65d76697` and removes superseded
Shell/Python/Java-adjacent orchestration. The immutable preceding counts and
Live results above remain historical. The current P5b tracked inventory is
**51 Shell files / 10,361 physical lines**, down from 102 / 22,140.
Both minimum numeric gates are met. The revised tracked inventory also has
**9 Python files and 3 Ruby files**. The count is a measurement, not proof
that all S5 acceptance criteria passed.

| Retired responsibility | Current test owner | Intentional verification loss |
| --- | --- | --- |
| R11–R15 old critical-consumer observation, Gateway/FIX/Kafka adapters and dedicated Shell contracts | `RestingBuyKubernetesTest`, `KubernetesCriticalDelivery`, `KubernetesGatewayRecovery`, `KubernetesMatchingRecovery`, `KubernetesTradingClose`, and service tests | Separate all-partition, bounded-observation timing, and obsolete CLI/schema baselines are no longer independently certified. |
| R16/R17 independent Market Data rebuild and public-stream Shell runners | `KubernetesMarketDataRebuild` and `KubernetesMarketDataStreamer` through selected `verifyKubernetes`; existing seven-check verifier and gRPC observer | Independent operator verdict files and the older streamer assignment/placement profile no longer have a separate runner. |
| R18/R19 independent Query certification, synthetic policy approval Lab, and their fixture/contract runners | `KubernetesQueryBusinessRead`, `KubernetesQueryExecution`, `KubernetesQueryReplay`, `KubernetesQueryPolicyReplacement`, security/JDBC tests | Separate Python read-matrix/report schemas, synthetic approval authority, independent Lab namespace, and historical quiescent observation matrix retire. Actual V2/V3 Account catch-up fixtures remain synthetic. |
| R22 extra Matching deployed E2E helper, five-script operator/test group and unused native test executable | `KubernetesMatchingCrash`, `KubernetesMatchingRecovery`, CTest and retained Matching consumer tests | Manual worker-stop/whole-fleet ring samples, independent helper batch/latency schema, and a second process-crash assertion framework retire. No production HA claim follows. |
| Old full-local 62-phase Shell aggregate, Composer/build/job/topology phase adapters, source-format checks and dedicated skip/workload tests | `verifyAll` uses existing Gradle `manifestCheck`, Flyway/dependencies/CDC, Java suites, `nativeTest` and selected `verifyKubernetes` owners | Old Compose-only deployment/failure matrix, historical phase IDs/PASS reuse, per-phase result manifest, and `--skip-*` runner interface are not reproduced. Existing focused CDC diagnostic remains independently scoped and cannot certify full S5. |

The cutover updates remaining CI interpreter calls, operator navigation, and
report documentation together with their final consumers. It preserves the
real local image, topic, Flyway, resource, and CDC operator paths that still
have a current owner. The old full-local aggregate and synthetic Query Lab
cannot be selected as a second authoritative testing framework. No Shell
logic moved into Java strings or workflows to meet the numeric gates.

`verifyAllScope` now enforces a clean committed source, the supported
full-native preset, the selected resting-buy Kubernetes scenario, and the
51-file/10,476-line maximums. It also rejects a retained Kubernetes run,
nonprivate untracked source, excluded Gradle tasks, and CLI `--tests` filters
before any selected service test or Kubernetes deployment. `verifyAll` requires
nonempty, zero-failure/error/skip JUnit reports from its retained service,
dependency (including the ordinary dependency contract suite), manifest,
verifier, and Kubernetes test owners. It requires the Kubernetes final summary
to report `status`, `assertions`, `diagnostics`, and `cleanup` as `PASS`.
The `--tests` negative preflight was executed with a filtered Query test task
and rejected at `:verifyAllScope` before any service test. A
`-PkubernetesRetain=true` negative preflight was also rejected. These checks
do not substitute for executing the full task graph. Gradle configuration-cache
compatibility is not part of this documented complete-local contract.
Selected Live evidence from `cdab22d2` remains valid only for that source.
It cannot serve as the P6 final-source run.

The earlier final-language requirement in this plan still has outstanding
work: nine tracked Python files support the Query/FIX credential, policy,
HTTP, PostgreSQL collector and security fixture contracts. Three Ruby files
support local resource budgets and hard-reset safety. These still have active
tests or callers. The 2026-11-02 owner amendment directs retirement of
obsolete and duplicate behavior, not automatic replacement or deletion of
these safety owners. Shell reduction success does not prove final
Python/Ruby removal. Do not delete these files solely to meet an inventory
count or claim this remaining obligation is complete.

P6 complete-local acceptance remains **not executed** for the final P5b
source. Current Native Docker `default` reports a data root at
`/run/media/alexyu/250g_ext4/docker-data`, but a host `findmnt` places
that path on the 3.8-GiB `/run` tmpfs rather than an ext4 filesystem.
The root filesystem has about 25 GiB free and `kind get clusters` returns
no clusters. Do not build a fresh kind cluster on the current unverified
storage root. Do not delete unrelated Docker resources to create room.
Until the external storage/mount and canonical cluster prerequisites are
restored safely, the P6 deployed run and both cluster-mode claims remain
blocked. The current local source cannot claim a new P6 PASS.

### 2026-11-08 P5c: 80% design-target retirement

This section supersedes the P5b current-state claims above. The historical
170-file / 34,923-line baseline and earlier dated PASS results remain unchanged.
The final existing tracked Shell inventory for this retirement slice is
**34 `.sh` files / 6,896 physical lines**. The 80% design limits are
**34 files / 6,984 lines**. Both independent limits are met by actual deletion,
not a changed threshold alone. `verifyAllScope` now enforces these limits and
counts an unterminated final physical line. The original 70% minimum remains
the historical specification, not the delivery standard for this slice.

The retired `cdc-verifier.sh` adapter had no executable caller after the
Kubernetes Connect reassignment runner was removed. The entire focused CDC
continuation had no compatible source-aligned evidence producer after P5b
removed the 62-phase aggregate. Its remaining Shell preflight, source
fingerprints, diagnostic tests, and Risk CDC observer were retired together.
The intentional loss is a standalone deployed Risk CDC pause/resume,
durable lag and Actuator zero/positive/zero observation, deployed log screening,
and bounded observer cleanup. `verifyCdc` still checks real PostgreSQL,
Kafka, and Connect transport faults and exact redelivery. It does not prove
the lost Kubernetes Risk telemetry behavior or Kubernetes Connect task
reassignment. Historical focused verdicts are not reusable acceptance.

The old Ruby host-resource calculator and fixture test are retired. They no
longer produce an independent phase-budget, malformed quantity, or init-container
peak calculation. `manifestCheck` and selected Jupiter resource/runtime checks
retain their narrower authority. The old synthetic Query/FIX Python fixture
generator, policy/HTTP tools, isolated SQL collector, and their contract tests
also retired after the last executable runner was removed. Current Java owners
are the Query HTTP/JDBC and startup suites, `KubernetesQueryCredentialsTest`,
`KubernetesQueryPermissionMatrixTest`, `KubernetesFixCredentialsTest`, and the
selected deployed Query R18/R19/R21 assertions. They do not provide the
retired synthetic Lab CLI, independent PKCS12 bundle inspector, or scratch
fixture selection verdict. The Query `postgresJdbcTest` command remains as
a compatibility task that depends on the canonical `test` suite once.

The former Ruby hard-reset test was replaced by `HardResetSafetyTest` under
the existing Kubernetes JUnit owner. It invokes the real Shell reset and
manager scripts through an isolated allowlisted fake CLI path. Ten original
positive and rejection scenarios retain their exit status, messages, and
exact mutation order. The standalone kind manager source-layout test retired.
`manifestCheck`, actual `manage-simplematch-live.sh verify`, and the isolated
CI kind integration smoke retain their separate scopes. The old sensitive-log
test now runs inside the existing dependency diagnostic test. The nine-line
Git hook installer was replaced by its direct `git config core.hooksPath`
command. The matching fleet external strict operator gate remains available:
its JSON checks now use `jq` instead of embedded Ruby and still require
15 Ready owners, exact Lease holder/expiry, RWOP PVCs, and image identity.
The external Kafka topic tools and focused R20 dependency diagnostic remain
intact, with their independent operator and negative safety responsibility.

This slice leaves **zero tracked project-executable `.py` and `.rb` files** and
no embedded Ruby/Python in the retained `.sh` files. It did not create a
replacement interpreter program or a second certification orchestrator.
The remaining Shell metric does not count existing extensionless Git hooks;
those were not renamed from `.sh` to achieve the target. The private
untracked `.env`, `.secret`, `.scratch/`, and `secrets` inputs are excluded
from source accounting and must not be inspected.

The Docker data root and cluster blocker above was resolved by the separate
Native Docker operator work. On 2026-11-08, the `alexyu` CLI used Docker
context `default`, data root `/mnt/250g_ext4/docker-data` on ext4, and
Kubernetes context `kind-simplematch-live` with four Ready nodes. The kind
binary is at `/home/alexyu/go/bin/kind` and must be available on `PATH` for
the selected verification. This environment observation alone is not P6.
Only a fresh `verifyAll` against the committed final source can close P6.

The first P6 attempt on committed `e46a43d4` passed `verifyAllScope`, native
CTest (81/81), and static analysis. It failed at `kubernetesBuildPreflight`
before workload deployment. The effective user-level Gradle property still
selected deleted Docker context `desktop-linux`, overriding the repository's
`default` fallback. The current source rejects this setting during
`verifyAllScope` and the documented invocation explicitly supplies
`-PkubernetesDockerContext=default`. Do not count the first attempt as P6 PASS.

## 2026-11-09 final S5 P6 evidence and handoff

The earlier dates, counts, blocked attempts, and selected-only reports above
remain historical. They are not retroactively upgraded. The complete-local
acceptance for the final executable S5 source is the committed fix
`1a3fa704f37873acacab54415ce794171fd4456a`, now delivered on `master`.
The first complete attempt on `fa035bdc` failed inside the R11 PostgreSQL
zero-Pod observer: one 20-second Matching `SIGSTOP` window included the FIX
rejection, SQL, CDC/Kafka observations, PostgreSQL scale/delete, and Pod poll.
`KubernetesCriticalDelivery` now uses two independent bounded pauses with
an intermediate CDC-held SQL and unchanged command-offset check. The original
20-second cap, owned SIGCONT, durable delivery oracles and cleanup are retained.
Focused RED/GREEN regressions exercise deadline separation and failure
restoration; no timeout was enlarged to obtain a passing run.

The source-aligned complete invocation was:

```shell
./gradlew verifyAll --offline --no-daemon --console=plain --max-workers=2 -PnativePreset=full-native-dev -PkubernetesScenario=resting-buy -PkubernetesRetain=false -PkubernetesDockerContext=default
```

It returned exit code **0**, `BUILD SUCCESSFUL in 37m 17s`, with 194 Gradle
tasks (55 executed, 139 up-to-date) and **81/81** Native CTest cases passing.
The single required `RestingBuyKubernetesTest` JUnit report records one test,
zero failures/errors/skips. Fresh dedicated-mode run
`6364220d-c45a-43e2-9100-daf098e78046` stored evidence under
`out/verification/kubernetes/7458c622-11ad-4cdd-8f83-69bc519582ef/`.
Its `summary.json` states `status`, `assertions`, `diagnostics`, and `cleanup`
all `PASS`; the run-owned namespace has been removed, while the canonical
four-node kind cluster remains intact. `matching-pause.json` records
`restored=true`; the same run contains both rejected and accepted FIX receipts,
the durable fault facts, and the published Matching outage event.

The immutable evidence input fingerprints are runtime
`025ade2427eaa7bed00bc499a46bb9515662c9d7b742744947cc74a8c659c954`
and Kubernetes verification
`24efd110a5c83c0438c32740e180d29faaf889f284759328803d5cc901fabbd7`.
`KubernetesSource` excludes `.md` files from both fingerprint sets. This dated
documentation update does not alter executable inputs, task selection,
acceptance semantics, or the tested source fingerprints; it does not require
relabeling the recorded result or repeating deployment.

The final tracked inventory is **34 `.sh` files / 6,895 newline-counted
physical lines** (both below the 34-file / 6,984-line design target) and
**zero `.py` / `.rb` files**. The exact baseline was 170 Shell files / 34,923
lines. The P0–P5 retirement decisions and intentional lost checks are recorded
above and in the phase-graph retirement contract; retained R11–R22 owners
and their Gradle discovery appear in the P5b owner matrix and `verifyAll`.
Source/skip/filter/retention negative gates fail closed. Current H2 tests and
runtime dependencies have been retired; required SQL semantics use PostgreSQL.

Both dedicated reuse and run-owned disposable creation/deletion are supported
by the existing kind lifecycle implementation and test contracts; Issue #200
records historical live disposable cleanup evidence. The above final-source
37-minute run exercised the **dedicated** mode only; it is **not** a second
final-source disposable full-Live result. No unsupported production HA,
all-partition fault matrix, Kubernetes Connect reassignment, or production
performance claim follows. The independent push-selected business CI,
hosted resource budgets and final program-wide acceptance remain owned by
Issue #203 rather than Issue #202. The post-fix GitHub CI runs for Java,
CDC/Connect, and both local-resource jobs passed on the same executable
source, and the GitHub PR was withdrawn in favor of a normal local-master
fast-forward and push.
