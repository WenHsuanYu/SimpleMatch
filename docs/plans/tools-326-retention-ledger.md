# #326: tracked `tools/` source retention and migration ledger

**Latest owner decision:** keep a fixed verification image tag without an OS
lease; operators serialize runs on the same Docker daemon. Retire the
memory-measurement tests, forced NMT, redundant Git/build receipts and
custom Gradle/CTest verdict monitors. Use native task dependencies and test
selection; required business fixtures must fail their selected tests when
absent. CI changes necessary for this retirement are authorized. Historical
KEEP entries below do not override this decision or establish new PASS results.

**2026-12-12 continuation: B2, recovery and Gateway telemetry source.**
Following `cdf4825c`, independently reviewed slices were committed locally.
Each slice passed both scoped Standards and Spec review with no outstanding
P0/P1; optional P2 coverage suggestions are not deployed acceptance.

| Commit | Slice | Actual focused evidence |
| --- | --- | --- |
| `8f9f2e4a` | Pure bounded Local backlog policy | 85967, 8/8 |
| `b879e856` | Explicit UMD operator recovery audit | 21149, 7/7 |
| `2033cc16` | OPEN-only bounded admission | 28156, 55/55 |
| `e0ad71ca` | State locking and deadline regression | 41637, 60/60 |
| `3b68bc0f` | Protection diagnostic isolation and reason cap | 12024, 62/62; 46527 PASS |
| `d21ca1a7` | Local policy activation | 37155, 36/36 |
| `4c1949ec` | Capacity and fault boundaries | 57921, 42/42; 82773, 4/4 |
| `c6b32639` | Pinned RF1/RF3 trace fixtures | SHA-256 verified |
| `cfe4fd76` | A0-A3 replay | 71381, 44/44 |
| `a50cc843` | Real Kafka visibility and Prometheus | 5977, 10/10; 55801, 1/1 |
| `9a103531` | Authority-independent metric accounting | 35496, 10/10 |
| `372872ca` | Optional Boot OpenTelemetry | 62276, 2/2 |
| `50a72ca6` | Optional Gateway gRPC context propagation | 66400 PASS |
| `956a4433` | Post-quarantine recovery regressions | included in 88466 |

RED 7005 reproduced the uncapped diagnostic reason list. RED 80932 reproduced
blocked registry callback and gauge-registration failure with the prior code.
Both were corrected and re-reviewed. FunctionCounter registration happens
outside the authority lock; durable operation acceptance precedes local
counter increment. The gRPC test now guards partial startup and bounded
termination and waits for both successful and failed export completions.
Its synthetic RPC success is not a deployed durable admission witness.

Native Gradle lock generation (41255, 79796, 89384) exited zero. The final
module/version keys match the pinned candidate; the baseline-compatible
generated lock omits 275 testPmdAuxClasspath and 13
testFixturesPmdAuxClasspath memberships found in the pinned lock. Ordinary
pmdTest/pmdTestFixtures passed (13660). No manual lockfile padding.

At candidate source 88466: Gateway check and root staticAnalysis exit zero;
XML52656 = 469/469, zero failures/errors/skips. Native exporter 11263 = 9/9;
offline resting-buy render succeeded; manifestCheck 83868 exit zero,
XML25435 = 27/27 clean. These are worktree results, not final clean HEAD
qualification. FinalMatchingEventFixConsumerTest's inherited candidate
timeout-observation change is still uncommitted and requires separate review;
no production or gate timeout/retry setting was changed. Shared profile,
telemetry overlays/witness and associated documentation remain uncommitted.
No official Fresh Kind, cold full campaign or unfiltered verifyAll ran.

The tracked tools delta relative to 1c6cdff3 is 231 files, +2586/-17417
(net -14831 lines), not a final whole-repository metric. Original index
blobs 8b861c370e653720277fdfc6f3466e5823d83df3 (runbook) and
1ff7d5c40ec79f16e979f4f8384ba430b227a79d (Kubernetes Gradle) are unchanged.
The owner's staged-path preservation and formal verification deferral remain
in force; no clean final acceptance commit is asserted. Readback 46134:
all eight prioritized issues remain OPEN. Reuse existing source-aligned
Postgres, CDC and immutable-artifact evidence; no redundant live campaigns.

**2026-12-12 Gateway strict-admission convergence for #333/#325.**
Six independently reviewed local commits after `f85b37cb`:

| Commit | Slice | Changed lines | Actual verification |
| --- | --- | ---: | --- |
| `675464bc` | Three fresh observations and quarantine recovery | 466 | 52207, 338/338, staticAnalysis PASS |
| `f808b35a` | Failed collection and scoped offset classification | 148 | 65641, 343/343 |
| `4ac83c2a` | Native capacity cannot grant or retain OPEN when saturated | 341 | 55748, 354/354, staticAnalysis PASS |
| `e23dd743` | Bounded Matching source progress diagnostics | 482 | 25919, 364/364 |
| `f95fe2bc` | Independent source replay baselines | 428 | 60504, 52/52 focused |
| `eb064a6e` | Pinned opened topic pair and Risk close authority | 441 | 35441, 392/392, staticAnalysis PASS |

All listed final Gradle executions and commit hooks exited zero.
Standards worker-13 and Spec worker-10 independently reviewed each slice.
Resolved blocking findings: common offset classification had incorrectly
downgraded normalized critical contradictions; normalized saturated READY
could qualify; expired Matching windows could resurrect old backlog times;
equal-time Kafka generation or Risk identity changes could renew trust.
Actual intended REDs: 3855, 2167, 9451 and 99413. Matching independently
sampled crossed offsets PAUSE; normalized critical contradictions still
INTERRUPT. The final test-only capacity correction (35441) was independently
re-reviewed GO 0/0/0 by both axes. Nonblocking Standards suggestions remain:
additional collection failure/reopen sequencing and mixed sample-start versus
completion-clock coverage. Source pinning is process-local, not proof of
cross-restart durability. These commits retain strict zero-lag admission.

All 41 original Gateway candidate files were byte/hash verified and restored
(80594); retained the reviewed history, critical contradiction, Matching
crossed-offset classification, capacity reason, saturating streak and tests.
The exact original backup is retained under
`out/verification/gateway-326-ready-slice/` until candidate convergence.
Both original staged Gradle/runbook blobs remain unchanged. The restored B2,
dependency/lock, telemetry and shared profile changes are still candidate
worktree changes, not part of the six strict-source commits. No deployed
admission witness, new Fresh Kind or unfiltered verifyAll was executed.

The restored candidate passed 70650 (Gateway check and staticAnalysis),
but independent core reviews found two remaining issues: expired or invalid
critical-consumer history reused a previous backlog window (Standards P1),
and a caught-up owner replacement PAUSE counted as one of the three recovery
reports (Spec P1). Focused RED 94713 failed all five intended regressions.
Expire only the observation window, retain the cursor comparison baseline,
require fresh complete recovery samples and reset the streak before returning
the authority-change PAUSE. Both reviewers re-reviewed these fixes GO 0/0/0.
After correcting test formatting (51033 failed Checkstyle only), final 85938
exited zero: 464 Gateway tests, zero failures/errors/skips, root staticAnalysis
PASS. `0f5d17ca` commits the critical-consumer history and its four direct
regressions (220 lines, hook12341 exit zero); production B2 activation and
its caught-up owner recovery regression remain in the candidate worktree.
This is integrated candidate verification, not a clean final-source Gate
or a deployment/calibration verdict. Broader telemetry, dependency locks and
profile changes were not covered by the scoped core GO. Readback 67286:
all eight prioritized child issues remain OPEN; no actual campaign performed.

**2026-12-11 continuation (fresh independent reviewers authorized):**
`fb79c098` commits #334 exact-header redelivery (+28/-3), Standards
worker-1 and fresh Spec worker-11 GO 0/0/0. `8f618211` commits #330
native Job log handoff (+138/-252), prior Standards worker-1 and fresh
Spec worker-10 GO 0/0/0. The reviewed scope matches check22153 and
XML23061 (67 verifier, 167 Kubernetes, 27 manifest, all clean). Actual
deployed Risk acceptance/rejection and redelivery remain UNVERIFIED.

#332 native Docker component build 79720 exit 0 on the approved 541137
bytes and current Dockerfile, explicit default context, AMD64, --no-cache:
RUN and COPY executed, pinned upstream base content reused. The untagged
result sha256:f30c1d46568a25d951fa7ab18b329ba7133e2d9270bce9bed26f72d56298d356
copied and verified the approved SHA as nonroot in private tmpfs (77071).
Appending one newline to the copied payload with unchanged expected
checksum caused sha256sum to fail (26030, exit 1). No remaining containers;
exact new untagged image removed (57779), original verification-local
image ID f794145a52fc unchanged. No cluster or registry mutation.
This is not actual Kubernetes mounting or a formal campaign build.

#333 candidate native task graph negative 56958: mixed shared and focused
entry points rejected before any image/live action (dry-run, exit 1).
Positive 72033: separate shared resting-buy and focused Unified dry-runs
both exit 0, each selecting its own live test task. No live execution.
Worker-12 source audit: #329 scoped source GO, #333 final acceptance
NO-GO 0/3/1, pending Gateway source closure, shared profile/telemetry
closure, actual lifecycle and shared evidence. The #267 owner-approved
50 IOC supersedes stale 250 wording in #325; no extra stress campaign.
No active memory attribution gate references found in tools/scripts/
build-logic/workflows (15112); existing #310 live proof remains pending.

`96949f69` integrates the Gateway source-identity sampling slice required
by #333/#325, eight paths +377/-47. Actual Gateway check 25697 exit 0,
XML56970 329/329 clean, root staticAnalysis1568 exit 0, pre-commit98122
exit 0. Independent Spec worker-10 GO 0/0/0; Standards worker-13 GO
0/0/1 (nonblocking direct cumulative-deadline and ZERO_UUID test gap).
READ_COMMITTED, bounded shared deadline, before/after generation and
topology, earliest timestamp and consumer source checks are preserved.
Strict zero-lag remains; no B2 activation or dependency/lock changes.
All 47 original Gateway candidate files restored and hash-verified
(21088); temporary backup and scripts removed. Both original staged
blobs unchanged. Remaining candidate is not committed or qualified.
At this source checkpoint tools/ reduction versus 1c6cdff3 is 229 files,
+2519/-17406 (net -14887 lines), not an acceptance verdict.

**2026-12-11 owner priority: eight OPEN #326 children.** Focus on
#329/#330/#332/#333/#334/#338/#339/#340. Other tickets are dependencies
only where necessary; formal unfiltered verifyAll remains deferred.
At committed HEAD `50abaf9d`, native `git diff --shortstat` against the
initial clean integration `1c6cdff3683be2aa45d4de6e82b7c545b52e1952`
for `tools/` reports 222 changed files, +2378/-17222 (net -14844 lines).
This is a source reduction receipt, not an acceptance verdict. The original
staged Gradle/runbook blobs remain unchanged.

**#332 current OCI component witness:** approved 2026-08-17 Local FINAL,
541137 bytes, SHA-256
`3107a01e84724fc0742b6648ceeb158409d7bea69f2179a5a35769613ee0295c`.
Existing immutable linux/amd64 image ID
`sha256:f794145a52fc3a4624697e075603dc281fa288387c06446d5e5a9b93652cc3c5`.
Native Docker session 68659 read the payload checksum; 49796 copied the
actual payload and checksum using the OCI init command into a private tmpfs
as UID/GID 10001, verified the expected SHA and exact size, exit 0.
14795 repeated the copy with a wrong expected SHA, exit 1. Containers
were ephemeral (--rm, no pull/network, read-only root); no image tag or
cluster was changed. Earlier 921601-byte synthetic OCI witness remains
historical; this is not a fresh cold build or mounted Kubernetes workload.

**#338/#339 alignment:** native PostgreSQL bootstrap/publication SQL,
`tools/postgresql-bootstrap` and `tools/dependency-tests` have no committed
delta from `aa8c45ec` through `50abaf9d`. Reuse the real `verifyPostgres`
2/2 and `verifyCdc` 8/8 receipts (38665/41586); final integrated readiness
and shared run evidence remain open. #329 native lifecycle and #334
minimal observer source receipts remain applicable, but no new actual Kind
lifecycle or deployed raw observer parity was executed in this slice.

**#330 native Job handoff candidate:** replace private `.ready`,
`.collected`, `.exit-code`, `kubectl cp` and evidence-directory negotiation
with the run-owned successful Job/Pod result and one compact typed JSON
business observation in the native verifier log. Keep the actual Risk
admission/reconciliation, Kafka command identity/bytes and independent
PostgreSQL admission/Outbox comparison; no second PASS verdict. Remove
the exclusive shell wrapper and evidence-directory helper. Scoped diff
14 files +138/-252 (390 changed lines). RED 80390, subsequent compile,
PMD and Checkstyle findings corrected; 89177 exit 0, 178 tasks
(7 executed, 171 up-to-date), XML 167 Kubernetes, 27 manifest and 66
Risk verifier tests, zero failures/errors/skips; staticAnalysis PASS.
Standards reviewer worker-1 GO 0/0/0. Independent Spec review not yet
received. Actual cold-built image, deployed accepted/rejected outcomes
and native Job log handoff remain UNVERIFIED. Preserve the active #334
raw Kafka observers needed for real source/offset/transaction oracles.

**#334 current retention and redelivery checkpoint:** all eight prioritized
children were read back OPEN; #312 is CLOSED with a reviewed RETAIN DOMAIN
ORACLE decision (not native CLI parity). Its pinned Kafka 4.4.0 evidence
shows an aborted-only range advancing to physical offset 2 despite CLI exit
0 with no continuation; binary/header framing and read_committed LSO also
prevent equivalent CLI replacement. Retain the warm observer, physical
Matching event observation and intentional cancellation redelivery callers.
The remaining mTLS snapshot API is used by KubernetesUnifiedMarketData;
RecoveryEvidenceVerifier is still invoked by local-resilience.sh, and
CdcPublicationVerifier has live verifyCdc Java callers. Historical
Market Reference delivery YAML is not an active builder and is preserved.
PostgresPrincipals and native CDC provisioner retain real fixture callers;
do not retire required authenticated privilege or publication assertions.

The redelivery candidate at base `7ae3b9a9` preserves ordered Kafka
headers alongside the existing exact key/value and physical offset checks.
RED 98107: two of five tests failed (outgoing headers absent; missing
read-back headers accepted). GREEN 45471: five of five passed using the
native ProducerRecord headers and ordered Header equality, including
repeated keys, binary, null and empty values. No new observer or receipt.
Affected full checks 22153 exit 0 (177 tasks, 16 executed), XML 23061:
67 verifier, 167 Kubernetes and 27 manifest tests, zero failures/errors/
skips, root staticAnalysis PASS. Two code paths +28/-3; Standards worker-1
GO 0/0/0; independent Spec verdict pending. Actual deployed redelivery
remains UNVERIFIED. #330 component evidence is still valid; its separate
Spec reviewer wake attempts did not produce a verdict. No new Kind run,
verifyAll, protected-resource action, or ticket closure.

**2026-12-11 independent AC continuation (owner defers verifyAll):**
the source commits `a553b9cd` (Query, 183 changed lines), `2f0abafe`
(Persistence, 94), and `0387dee6` (Native, 486) supersede earlier WIP
receipts for those paths. Query strict bootJar/check 84839, 345/345;
Standards and Spec GO 0/0/0. The Query HTTP trace regression proves
authorized 200, denied 401, exact W3C parent, and no raw URI/UUID/token.
Persistence RED 57776 lacked the listener CONSUMER span; GREEN 31232
28/28 and strict bootJar/staticAnalysis 53857 passed. Native Boot listener
observation retains read_committed/manual_immediate and proves committed
offsets 2/4, aborted offset 0 excluded, durable next 5, trace parent,
and no event-ID hex in span fields. Both reviews GO 0/0/0.
Native RED 24430 lacked the production run_owner seam; GREEN 65958 build
and 89833 non-live CTest 248/248 (14 live/artifact cases excluded).
The actual owner guard invalidates and revokes before driver teardown;
the latch regression proves no stale READY publication after invalidation.
Standards and Spec source GO 0/0/0, with direct sticky-terminal-to-FAILED
fallback evidence still limited. Pinned clang-tidy, real fixture,
deployment, and hot-path cost remain UNVERIFIED.

**#324 retained evidence, not a fresh workload:** exact RF1 and RF3
fixture SHA-256 respectively
`6eced4bbc812c47cc721cfd1e0b52b59dd2ba65e21c2e323fbe422e9a1f7a861`
and `ebfd29f9654ef270e14374536b31661995e092f61bda78a83fd42be1844ce514`.
Existing MatchingBacklogAdmissionTest XML has 42/42 (no failures, errors
or skips). RF3 healthy rounds: A0/A1 one false pause each, A2/A3 zero;
strict detection 513/507 ms and pause 34124/34109 ms; A3 max gap 5
and final next 51 then 101 on each owner. Idle remains OPEN for all.
RF3 A3 stall detection 3503 ms, overload 2508 ms; max gaps 5/41,
respectively. RF1 A3 stall 2004 ms and continuous backlog 4043 ms,
max gaps 5/41; healthy A0/A1 pause 53236 ms, A2/A3 zero.
Historical replay thresholds 2s/4s/5s and synthetic pressure controls
are not deployed policy or production latency. Current Local OPEN
candidate uses 8s freshness/stall and 12s continuous backlog; outside
OPEN and non-Local retain strict admission. Gateway 452/452 is earlier
candidate evidence, not a final committed source receipt. The lockfile
and controller test deltas exceed 500 changed lines individually;
semantic integration and current exact-source reviews remain outstanding.

**#341 E witness continuation:** the shared manifest enables Persistence
tracing only in the diagnostic overlay. RED 87686 missing env, GREEN
9678 check/manifestCheck. Spec configuration GO 0/0/0; witness P1/P2
required Query/Persistence positive spans and accurate documentation.
The uncommitted follow-up adds an authorized Query freshness HTTP
request with unique W3C trace/parent and a matching Persistence CONSUMER
span from the existing stress window, separately from RPC ancestry.
RED 46285 missing trace predicates; 59595 failed Checkstyle text-block
formatting; GREEN 54965 check/manifestCheck exit 0, ordinary 166/166,
manifest 27/27, zero failures/errors/skips, affected static checks passed.
No new stress workload, no trace as durable business authority.
UMD telemetry, Native SDK/export qualification, infrastructure metrics,
exact final witness dual review and live proof remain outstanding.
The original staged cold-build/runbook blobs remain protected. No
formal Fresh Kind campaign or verifyAll launched in this continuation.

**2026-12-11 convergence receipt (#326/#338/#339):** the three-way
merge-tree of committed tools HEAD `efcfb1c7` and Solution B
`164e0c7d` equals the latter's tree `7b600ff3c5dca160441c497a0ffc1714610d9548`.
The existing staged cold-build Gradle and certification runbook WIP is
excluded from this source slice; the other worktree's WIP remains untouched.
Bring the native PostgreSQL authority corrections to the tools branch:
validate Flyway authority before history, retain actual rollback and restricted
migration tests, and reject SCRAM/default ACL/publication-owner/function drift.
Retire the static CDC port probe, keeping native binding and actual CDC.
RED 8813 failed the wrong-migrator/no-history assertion; GREEN 66541 passed.
Session 38665 (71 tasks, 16 executed) passed verifyPostgres, affected static
checks, builder/Kubernetes ordinary checks and manifestCheck; PG XML 2/2.
Session 41586 verifyCdc exit 0 (7m18s), CDC XML 8/8, zero failures/errors/skips.
Independent Standards GO 0/0/0 and Spec GO 0/0/1; the P2 stale Redis reference
in the CDC guide was corrected. These are component-source receipts, not a
clean final-tree or deployed certification. #338/#339 remain open pending
their shared live acceptance and dependency reconciliation.

**2026-12-11 Query/Risk convergence (#330/#340):** port the #319
`164e0c7d` qualified, non-default Matching listener cursor and dual-topic
regression; preserve Account's independent listener factory. RED 87075
failed the listener assertion before the production fix. Session 1751
passed the full Query (343/343) and Kubernetes ordinary (158/158) suites
and affected Checkstyle/PMD/SpotBugs, zero failures/errors/skips.
The existing RestingBuy campaign now includes the #319 Risk zero-limit
rejection witness: real API outcome, exact durable journal, no matching
outbox and unchanged command positions. No extra campaign or gate.
Standards and Spec both GO 0/0/0 on the five source paths.
The deployed rejection is still UNVERIFIED. The 50-IOC #319 retained
diagnostic run failed Query convergence before this listener correction;
it is not a passing Gate 4 receipt.

**Remaining shared acceptance:** #329 native lifecycle and #332 OCI
delivery require actual shared startup/cleanup and mounted-byte evidence.
Keep #330 open until its real rejection is observed. #334 remains blocked
by #330 for final acceptance, but its orphan snapshot CLI retirement is
implemented independently of the deployed rejection.
Keep the live TLS snapshot and minimal physical Kafka observer; #312's
aborted-only range counterexample precludes raw console CLI substitution.
Do not treat two fresh TLS subscriptions as proof of pre-fault stream
termination. #338/#339 component receipts above do not discharge #333.
#310/#325/#314/#286 remain open. No second Fresh cluster or formal
unfiltered verifyAll was launched; the existing retained diagnostic
cluster is not a fresh acceptance environment.

**2026-12-11 orphan retirement (#334/#310/#326):** remove the two unused
snapshot JavaExec entry points, their CLI argument/JSON/ready-file adapters,
legacy plaintext recovery observer and exclusive test. Retain the active
mTLS snapshot observer and move request/identity assertions to its TLS test,
including event, source event, session, sequence, partition and offset.
The old matching-event-outage-observer Pod, eight unconsumed Shell fixtures,
unused static resource-budget inventory and unused Unified topic flag are
removed; historical system-observation baselines are unchanged.
Source delta: 21 paths, +26/-912 before ledger edits. No new interface.
The retained Matching observation and redelivery CLIs have actual callers
in KubernetesCriticalIoc, KubernetesCriticalDelivery, KubernetesQueryExecution
and KubernetesMatchingRecovery. Keep them and the warm Kafka listener:
the current raw event page does not expose all their domain evidence or
perform the deliberate exact-byte redelivery. Do not trade these for a new
transport or omit the existing assertions.
Session 45157 exit 0: verifier check 67/67, three selected real UMD
Kafka/PostgreSQL tests 3/3 (mTLS runtime, crash-before-ACK replay,
transactional cold restart), affected static checks and consumer compilation.
Session 91073 manifestCheck 27/27 after removing the unused topic flag and
fixtures; the subsequently removed standalone sleeping observer Pod had no
render/test caller. All recorded suites have zero failures/errors/skips.
No pre-fault stream termination is inferred from two deployed subscriptions.
Existing component results for PostgreSQL, CDC and Query remain unchanged.

**Campaign source readiness:** #333 native blockers are #328 (closed),
#329, #310 and #325 (open). Their live witnesses belong to the same run,
not prerequisite duplicate campaigns. The actual source gap is the #319
bounded Local backlog policy and required telemetry, including the latest
#325/#341 amendment. The 50-IOC #267 owner amendment supersedes the old
250-IOC text. Concurrent independent changes to the Risk credential denial,
stress/admission tests and safety documentation were observed and excluded
from this retirement receipt. The staged cold-build/runbook blobs and
other worktree remain protected. No final-source campaign has been run.

**2026-12-11 shared acceptance convergence (#267/#325/#329/#333):**
port the controlling 50-IOC contract (five owners, two waves of 25),
physical end and durable committed-next 11 for every partition, and
observation-only interwave OPEN/OPEN_ELIGIBLE. Any unexpected pause or
reopen fails; deliberate fault recovery retains authenticated operator OPEN.
Risk credential denial now scales to zero before removing the immutable
Secret, waits for deletion, and verifies the same denied replacement UID
recovers. RED 91417 rejected the old 250-order/third-wave contract;
RED 87756 rejected the old interwave reopen. GREEN 96436 and 53607
passed Kubernetes ordinary 158/158, manifest 27/27 and affected static
checks. Standards and Spec GO 0/0/0 for the nine source/spec paths.
The additive #333 single-lifecycle guard and runbook amendment have separate
dual GO 0/0/0: RED 44943 selected both live tasks; GREEN 78537 rejected the
mixed graph and accepted each valid single-lifecycle graph in dry-run only.
The guard remains unstaged above the protected original staged cold-build
and runbook WIP. Component receipts used a mixed working tree, not a clean
final-source image-bound campaign. Local bounded backlog policy and
telemetry convergence from #319 remain prerequisites; no shared live PASS.

**2026-12-11 Solution B source convergence:** retain `cbcd8144` and the
previous source-aligned PostgreSQL, CDC, Query and retirement receipts.
`1e79d2b5` ports the conservative observation timestamp: RED 90400,
GREEN 45817 (shared-config 53/53). `63939b0f` and `b76ddde9` integrate
the reviewed native publication capacity and CTest fixture lifecycle;
the non-live native suite passed 244/244 (61266), not the live fixtures
or pinned clang-tidy. `ae7214a0` ports native Kind membership and digest
acquisition (foreign-worker RED 45793, GREEN 91115 ordinary 159/159).
Reuse the exact prior #319 source review of 57b916b2; no debug-retain
lifecycle was imported. `0bc7bfb6`, `317236ec` and `538445c3` integrate
Account tracing and Risk Prometheus/gRPC tracing with native Boot dependencies.
Account/Risk XML 171/171 and 249/249; all counts here exclude failures,
errors and skips. The combined Java source checks ran before these commits;
the pre-commit checks also succeeded for those scopes.

The Gateway candidate imports #319 `164e0c7d` B2 and telemetry. Its
environment regression RED 19244 rejected the global eight-second change;
Local uses the approved 8s freshness/stall and 12s backlog windows, while
non-Local retains 5s freshness, collection strictly shorter than freshness,
and strict zero-lag admission. GREEN 19095 Gateway check 452/452 after
explicit Local fixture configuration; the initial fixture compilation
failure was resolved by recompiling the unchanged test fixture (57616).
No new timeouts, retries, gates or production B2 permission.

The shared-campaign diagnostic candidate reuses the existing #319 optional
stack, metrics/trace/outage witness and recovery counters; focused Unified
keeps the core-only profile. RED 96555 lacked the five diagnostics;
GREEN 33613 ordinary 164/164, manifest 26/26, affected static checks;
the retained bounded exporter unit tests passed 9/9. The initial
Checkstyle line-length warning was corrected. No second live campaign.
Do not treat these mixed-working-tree results as a clean final source.
The latest #341 E amendment still requires all seven runtime diagnostics,
infra metrics and Native off-loop coherent safety observation/terminal
invalidation plus qualified native SDK/export isolation. The baseline
fallback is not a substitute for that proof. Final integrated dual review
is pending: worker wake requests returned PRIME_TRANSFER_IN_PROGRESS.
Gateway and diagnostic-stack integration remain uncommitted candidates;
the Gateway lock delta alone exceeds the ordinary 500-line commit limit.
Do not squash or partially stage an incoherent source closure to evade it.
The original staged cold-build/runbook blobs are preserved; the additive
focused-profile property remains unstaged. #329/#330/#332/#333/#334/
#338/#339/#340 and #325 remain open; no new Fresh Kind or formal unfiltered
verifyAll ran, and Hosted is UNVERIFIED.

**2026-12-11 additional convergence and independent review receipt:**
The #327 read-only audit was pinned to
`08a72093e37e0b08d9409170933ef26c0272b22d`, tree
`5104271e23367fc3d67cd9eb535a54eabadc3745`.
Worker-8 Standards found no effective CI/CDC source regression; worker-9
Spec NO-GO 0/0/2 for historical ledger lines 192 and 397 of that tree.
Both documentation findings were corrected by `80b5b12b`, tree
`c2a4c03b30b349ec265bdf06f43ff66c4672753b`. #327 remains CLOSED on
its existing corrected-source receipt. The rejected `6740524c`,
`9d740ee8`, `7fc627c6` changes and dependent fixture remain reverted;
only approved retired artifact uploads differ in the affected comparison.
Do not reuse reverted-source PASS; 50674 covers seven injected cases,
91963 fresh CDC 8 and recovery 80 (ordinary 47 cached), 62107 cached.
Hosted CI remains UNVERIFIED; #310/#312/#340 are separate acceptance scopes.

Account metrics `b50583cb` is integrated (34 changed lines, previous
dual GO). Query analysis lock normalization `ff321667` is 480 changed
lines: only existing PMD configuration memberships, native lock task
32983 exit 0, Standards GO; no separate Spec verdict for this metadata
slice. Persistence metrics `525a3c44` is 490 changed lines: native
Prometheus registry, existing PMD memberships, real HTTP scrape test
2/2; worker-8 Standards and worker-7 Spec GO 0/0/0.

At integration HEAD `525a3c44`, Query telemetry remains an uncommitted
candidate. Worker-8 prior NO-GO 0/1/0 identified the production runtime
lock gap; worker-9 NO-GO 0/1/1 identified raw HTTP URI identifiers
and trace identity evidence. Native bootJar lock resolution 34122
corrected packaging. Privacy RED 45521 reproduced the raw UUID;
the native ServerRequestObservationConvention suppresses high-cardinality
request identifiers, preserving route observations. Authorized/denied
HTTP, exact W3C trace and parent identity, and privacy tests pass.
Strict bootJar, Query check and affected Kubernetes checks 84839 exit 0,
Query XML 345/345, no failures/errors/skips. These are source-candidate
receipts, not a deployed trace qualification.

Native off-loop candidate: RED 43417 missing publisher; builds 32756
and 64969 completed. Owner-only typed snapshots, one pending latest value,
one in-flight writer, generation invalidation, atomic publication and
failure propagation. Original observation timestamp drives liveness;
stale/future/missing values cannot gain freshness from a rewritten file.
Existing probe test initially failed without the required timestamp,
then passed after the fixture and negative assertions were corrected.
Non-live CTest 30853 exit 0, 247/247, explicitly excluding kafka-integration
and approved-local-artifact labels. No pinned LLVM 21.1.6 qualification
(installed 21.1.8), live broker/Lease proof, cold image or hot-path cost
claim. Safety boundaries may still wait for filesystem publication.

Kubernetes diagnostics candidate: bounded 2 MiB HTTP body; RED 57426,
72968 for oversized response and missing Java metrics. Five Boot targets
and five matching owners, fresh UP and runtime metric evidence; Query
metrics/traces opt-in only in the shared diagnostics profile.
Manifest RED 72276 exposed absent Query tracing env, GREEN 17703 passed
ordinary 165/165 and manifest 27/27, including Checkstyle/PMD/SpotBugs
tasks; zero failures/errors/skips in XML. No live scrape or trace result.
UMD, Persistence tracing, Native metrics/tracing SDK qualification and
Kafka/Connect/Debezium/PG minimum metrics remain incomplete #341 E scope.
Existing diagnostic stack and fallback exporter are not final qualification.

Gateway B2 scoped 452/452 at 19095 remains valid only for that source.
No new production B2 permission; strict zero-lag outside Local OPEN,
manual OPEN and bounded Local backlog policy. A0/A3 deterministic
ablation is not live load calibration or recovery acceptance. Gateway
lockfile delta 517 lines and controller test delta 760 lines still need
dependency-coherent decomposition; baseline native dependency reporting
66860 did not normalize PMD locks. Original candidate restored exactly.
No arbitrary split, squash, pin change or rejected CI change.
The final integrated independent GO and clean commit closure are pending;
original staged blobs `8b861c37` and `1ff7d5c4` are unchanged.
Worker-9 re-reviewed Query as Spec GO 0/0/0; Native NO-GO 0/1/0:
matching_main.cpp exception unwinding could precede invalidation and
terminal writer failure could be swallowed. Corrected the inner exception
boundary to revoke effects and invalidate before driver teardown, and
propagate terminal publication errors to the post-join FAILED fallback.
Build 73791 and non-live CTest 75319 exit 0, 247/247. Owner-level
failure-path regression and independent re-review remain required.
Worker-8 re-review was requested but browser revival failed; previous
Standards findings are not a final GO. Query and Native remain unstaged.
No formal Fresh Kind or unfiltered verifyAll; Hosted UNVERIFIED.
Do not close #319/#326/#329/#330/#332/#333/#334/#338/#339/#340/#341
or downstream acceptance on these scoped results.

**Retro:** compare committed merge trees before replaying reviewed fixes;
then establish a failing current-contract regression in the destination.
Record scoped source/test evidence separately from shared live verdicts.
This avoids duplicate builds, obsolete parity suites and receipt tooling.

**B confidence boundary (2026-12-10, owner adoption of necessity table):**
retain the already accepted Redis retirement, native Bearer extraction,
Account Authority and paused Inbox simplification. Retire the deployed
permission-matrix engine, fixture constructor/parity tests, Secret UID and
data readback, policy digest/annotations, Pod/Deployment identity comparisons
for normal rotation, and second rollout poller. Keep a private namespace
ownership guard and native create/delete/scale/wait/rollout. Keep V1/V2/V3
and five principals: distinct grant-removal, retained-grant, disabled-identity
and Operations controls, plus all five/ten retired credentials. Direct HTTP
requests check effective version, authority-derived Account values, real FIX
order identity, Market artifact identity and Operations freshness. Full route
cross-products and snapshot/ownership negatives remain with the service tests.
Retire paused ConfigMap UID/bytecode readback, duplicate Job completion
checks and synthetic fixture parity/resource-constant tests. Keep both
stopped-window publications, exact broker positions, event identity, durable
inbox/projection/checkpoints and production hash/conflict semantics.
Do not replace retired tests with migration guards or temporary Python.
The retained reset owner clears all six real restricted-runtime tables;
the redundant converted cache-reset test and former cache mapper test are
retired. The existing authentication-negative test retains query-parameter
credential denial; the one-off Bearer spacing migration test is retired.
The bounded reset configuration keeps its 8-second transaction-budget
test; rollback failure remains covered at the rebuild controller boundary.
Gradle command 3 in session 59798 exited 0: 99 focused Query, 158 ordinary
Kubernetes, 27 manifest tests, zero failures/errors/skips; staticAnalysis
passed. The enclosing batch exit 1 was a no-match grep, not a failed build.
Session 46731 exited 0 after adding the minimal exact alias-set guard.
The paused publisher uses the native typed Kafka producer, not reflection.
The existing Kafka 4.2.1 runtime dependency now has an explicit test compile
membership (no new version or runtime dependency). The sole Job owner renders
its manifest directly; the retired memory planner's shared skeleton is gone.
RED 73069: native producer imports failed without the compile dependency.
Native lock update 87770 and GREEN 65594 exited 0; 158 ordinary Kubernetes
and 27 manifest tests, zero failures/errors/skips; staticAnalysis passed.
The full native offset observation remains: it proves the independently
observed paused append and all nonempty Account partition checkpoints, without
introducing a custom producer receipt protocol. V1/V2 and V2/V3 are retained
under the current #268 controlling amendment and #326 principal-count decision.
The remaining clang-tidy Python helper has a real CMake/Hosted caller and
owns #308 coverage; it is not a Query migration artifact.
No implication of a new deployed or Hosted acceptance.

**Query owner amendment (2026-12-10, #326 comment 7575517856):** fully retire
Redis Cache, its no-op adapter, shared property, unused native feature,
Compose/Kubernetes resources, cache-only security suite and Redis recovery
diagnostics. Do not replace them with another cache or compatibility facade.
Keep authorized PostgreSQL reads, repeatable-read snapshots, durable reset,
rollback, grant/credential transitions and source-backed replay.
Use Spring Security 7.1's native Bearer token converter with only the existing
single-header, length, space and sanitized-error compatibility boundary.
Local opaque credentials remain local; no external identity provider is added.
REDUCE the Account Outbox witness to the joined source event, topic/key and
authoritative protobuf identity/value checked at the HTTP boundary. REDUCE
paused Account catch-up evidence to exact event/topic/partition/offset and
projected Account identity/state/value, not a second raw payload hash oracle.
Keep production Inbox hashes and conflict handling, independent CDC exact-byte
and Matching source-completeness oracles, and all stopped-window checks.
RED session 42313 reproduced a cache cleanup failure after durable reset.
GREEN session 74805 exit 0: Query 346, shared config 52, recovery verifier 75,
ordinary Kubernetes 164, manifest 27, zero failures/errors/skips; bootJar and
root staticAnalysis passed. Session 76967 exit 0: Query security HTTP 37/37
(includes new spacing/alternate-source regression), affected static checks and
Shell dependency diagnostic contracts passed. The packed Query bootJar contains
Spring Security resource-server 7.1.0 but no Redis/Lettuce libraries.
These are scoped source/component results, not a new deployed acceptance.

**Controlling A owner amendment (2026-12-10):** retire the entire
`KubernetesQueryTransport` and its exclusive tests and call sites, including
same-socket and fresh-old-endpoint probes. Trust normal Kubernetes scale-down
and startup in a healthy isolated cluster. Preserve native bounded deletion,
zero desired replicas/no Pods before and after stopped-window publication,
rollout, actual new policy and grant transitions, retired credential denial,
source-backed reads and durable Account catch-up. This is scope retirement,
not equivalent old-connection proof. No production/emergency/partition or
forced-deletion certification. Historical A results below are superseded.
Current caller migration removes the transport-only reader/order arguments
and old port-forward. The retained lifecycle and both policy generations'
effective authorization/catch-up assertions remain. Session 66675: Gradle
exit 0 (177 tasks, 7 executed), ordinary Kubernetes 166/166, Query 385/385,
manifest 27/27, staticAnalysis PASS; no failures/errors/skips. The batch
exit 1 is the expected no-match grep for retired source references.
The four prior socket cases are intentionally retired, not skipped.
See the controlling #326 and #268 issue amendments. No fresh deployed R19
or complete Local acceptance is claimed.

**Historical A follow-up, normal Query lifecycle:** retained the then-current #268 actual
old-connection and fresh-old-endpoint HTTP blocking contract. Local has one
Query Pod, so the transport no longer needs a multi-Pod probe collection,
manual multi-resource close aggregation, or the unconsumed transport-block
JSON. The caller directly owns the Pod port-forward and one physical socket
using try-with-resources; the test still opens a fresh connection to that
same old endpoint. A complete non-503 HTTP status must fail even if later
headers are truncated. Actual loopback RED 77080 reproduced the false
success; GREEN 71767 covered both connection paths and the decisive status.
Affected aggregate 37941 exited 0: ordinary 170/170, manifest 27/27,
staticAnalysis PASS. No deployed R19 result or new CI/task wiring.
Retiring the entire physical-socket oracle would require an explicit
replacement of the current old-connection acceptance criterion; a healthy
graceful Kubernetes stop alone is not evidence of the retired assertion.

**2026-12-09 controlling decision:** the user explicitly rejected both
`6740524c` and `9d740ee8` and requested removal of their changes. Staging
commit `0d979832` restores all eight affected CI/CDC paths byte-for-byte to
`1c6cdff3`, including removal of the dependent `7fc627c6` CDC fixture and
cleanup changes. The earlier `b96a533c` remains intact. All collision-suite
and modified-preflight receipts below are historical, not current-source
acceptance. The roster is an initial historical inventory, not a current
file-count assertion. Do not reintroduce these candidates or request their
approval again. Preserve the existing CI contract. For temporary blockers,
advance independent issues and recheck the original blocker after five
minutes of other work; do not wait idle or infer closure.

**Authority:** the actual checked-out source and GitHub Issues #326–#340; this document
is a reviewable one-time inventory, not another runtime report, framework, schema,
tool generator or verification verdict. The appendix records **every tracked file**
under `tools/` including the new #327 integration regression at `6740524c`.
It is not evidence that a file is removable. `BLOCKED` means deletion is forbidden
until a source-aligned positive and consequential negative parity proof succeeds.

**Source boundary:** the initial clean integration/staging SHA was
`1c6cdff3683be2aa45d4de6e82b7c545b52e1952`; #327 implementation
commits `6740524c` and `9d740ee8` remain historical ancestors of staging;
their changes were removed by `0d979832`.
`master` was `62eff0bb2e668e8899e70de252788ac502897b94` with three foreign dirty
entries and remained read-only. No push, canonical Kind/registry, or foreign
`sm273-*` container operations are authorized. The module count in the appendix is
computed directly from `git ls-files` (plus the named new test); its per-file role
and disposition are **provisional engineering judgments**, not completed gates.

## 2026-12-09 controlling memory and Kind retirement

The owner's later decision supersedes the historical KEEP rows for #310
and #329 infrastructure identity verification. The original roster, older
commits, issue comments and execution evidence remain historical.
See #310 comment 7549079975, #326 comment 7549080436 and #329 comment
7549081025. This is a requirements retirement, not equivalent memory
certification. No mandatory cgroup/RSS/OOM, static budget, memory-attribution
or JVM-measurement oracle remains. Current workload completion and business
fault/recovery assertions are still mandatory.

- DELETE all 12 LocalMemory production classes and three exclusive test
  classes. Remove sampling and static-budget callers from BusinessEnvironment,
  Prerequisites, RiskCommandDeployment, FiveOwnerStress and UMD isolation.
  Keep the live paused Account Job template, FIX wave timing/receipt,
  Gateway admission, source offsets and Matching fleet/Lease/PVC assertions.
- DELETE DockerIdentity, OwnedKindCluster, KubernetesOwnership and KindTopology
  with their exclusive tests. Bind the selected Docker context and native
  Docker provider. Use the original Kind config with explicit run name and
  private kubeconfig; never adopt an existing same-name cluster. A native
  creation failure with residual same-name nodes requires manual inspection.
  Successful creation delegates deletion to Kind. Keep namespace UID and
  precise CRI/PID/Pod identities only in actual business fault tests; Matching
  signals target the captured Docker node ID directly, not a mutable name.
  Preserve the native Kubernetes one-control/three-worker-slot topology.
- Native Kind v0.32.0 tag 7f833477ffb28ae3ecbf5ea23e91300db19bb047:
  provider ListClusters/ListNodes select labels, DeleteNodes invokes
  docker rm -f -v, and delete.Cluster removes only the selected kubeconfig
  entry and selected nodes. Installed CLI help confirms explicit name
  override and idempotent delete. No actual Kind cluster was created.
- Memory-only regression session 65029: Gradle exit 0, ordinary 196/196,
  manifest 28/28, staticAnalysis PASS; 180 tasks, 10 executed.
  Temporary topology test 74197 RED (missing control plane accepted), 97345
  GREEN 2/2. Native fixture attempt 93285 failed on absent-container error
  text; owned residual neighbor fcee1369 and volume 80ea7aa6 removed and
  confirmed absent (72923). The first target's exact volume ID was not
  captured. Corrected probe 51468 PASS 3/3 with same-name refusal,
  wrong-context nonzero, idempotent native delete, neighbor preservation
  and both anonymous volumes absent, run 28e43bec-6825-44cd-af2f-fde27bdd7176.
  Independent follow-up 2164 confirmed no containers with this run label
  and both captured volumes absent. Temporary KindTopologyTest is removed;
  the transition-only NMT manifest assertion is also retired after its PASS.
- Final affected regression, session 33344: Gradle exit 0, ordinary 185/185,
  manifest 27/27, staticAnalysis PASS; 180 tasks, 9 executed, 171 up-to-date.
  All 212 executed tests report zero failures, errors and skips. No temporary
  probe or retired class reference remains in active tool/deployment sources.
  This is not a live Kubernetes or complete verifyAll result.
- Existing workflows, Gradle gates, historical evidence and canonical
  resources remain unchanged. Formal live acceptance and independent
  review are still required.

### Independent review correction

- Initial exact candidate tree 9f2a1d77fd46528faabc5977d064f394fa7cd490:
  Standards worker-10 NO-GO (0/2/0), Spec worker-7 NO-GO (0/1/0).
  The shared P1 was loss of the original physical Query task host; the
  additional Standards P1 was active documentation that still mandated
  retired measurements. Preserve those verdicts as historical.
- QueryStopFence now captures the exact original Docker node container ID
  for its business-specific old-task CRI/ctr/PID probes. Its logical node
  name remains available for the API ownership comparison. An unavailable
  original host fails closed. No generic node inventory is restored.
  Existing QueryPolicyReplacementTest adds one current-contract regression
  at the kubectl fixture and simulated Docker command seam. RED 64510
  failed the assertion because the substituted name appeared stopped;
  GREEN 41703 passed the old-task-still-live, stopped and unavailable
  cases. This is not a live Kubernetes fault proof.
- Updated the active Kafka diagnostics guide, operation manual, ADR-0015
  and ADR-0018 with the prospective owner decision. Historical resource
  acceptance remains explicitly superseded, not retroactively passed.
  Existing CDC fixture JVM options and Hosted workflow settings remain.
- Aggregate 35700 failed Checkstyle on the new test text-block formatting;
  corrected formatting without suppression. Final session 75118:
  ordinary 186/186, manifest 27/27, staticAnalysis PASS, 180 tasks
  (6 executed, 174 up-to-date), zero failures, errors or skips.
  Final independent re-review and live certification remain required.

### Later owner amendment — Query lifecycle trust boundary

The owner explicitly retires physical Query stop proof and the dedicated
same-name Docker Node regression prospectively. Earlier review and test
results above remain historical, not current physical-stop requirements.
Use the existing KubernetesScenarioTarget with native kubectl deletion
wait and zero desired replicas/no Pods under a healthy private cluster.
Remove QueryStopFence, CRI/PID/Node identity, process-stat parser, its
exclusive tests and physical-stop evidence fields. R18/R19 real FIX,
replay, projection, Account checkpoint/catch-up and HTTP policy assertions
remain. Matching's fault-specific fencing and SIGKILL remain distinct.
No forced Pod deletion, external node replacement or partition scenario
is certified. CNI route inspection is a separate proposed retirement,
not part of this change. See current #326 and #268 owner amendments.
Temporary native kubectl HTTP fixture sessions 44233 and 30884 passed:
zero Pods accepted, nonzero desired replicas and a residual Pod rejected.
No actual Kind cluster was created. The one-off test was removed.
Final affected regression session 57503: Gradle exit 0 (180 tasks,
8 executed, 172 up-to-date), ordinary 184/184, manifest 27/27,
staticAnalysis PASS, no failures/errors/skips (XML readback 45994).
The enclosing command batch returned 1 solely because the retired-reference
grep found no matches; the Gradle command itself returned 0.
No CI/Gradle task wiring changes, no real deployed R18/R19 claim.
Independent review of tree 67a417951e09c728cac39108804af72add6dfefe:
Standards GO (one nonblocking P2), Spec GO (zero findings).
P2 correction: observe UMD survivors after actual FIX IOC, rather than twice
consecutively before release. Affected regression session 41850 exited 0
(180 tasks, 6 executed, 174 up-to-date), ordinary 184/184, manifest 27/27,
staticAnalysis PASS; XML readback 4394 shows zero failures/errors/skips.
The earlier reviews apply to the reviewed tree; the P2 delta is explicit.

## Owner-approved A–H follow-up (2026-12-09)

Prior dual review of final tree 19eebbd8: Standards and Spec GO 0/0/0,
committed as dec263e4. A–H are approved, D2 conditional and H OCI-only.
See #326 comment 7551602200 and subsequent controlling issue amendments.
A/B remove CNI routing audit and repeated deployed policy matrices; retain
the distinct grant/identity transitions, real HTTP, source-backed data and
service-level authorization regressions. C removes the repeated native
control-plane stability gate, duplicate workspace lease and fileKey guard;
retain Gradle fixed-image lease, fresh directory, failure diagnostics and
owned teardown. C RED 46217 failed cleanup count; GREEN 42064 passed.
D1 retires report-only container/network/volume/image inventories.
D2 pinned Testcontainers 2.0.5, native Docker context default, postgres:18.4
image a02db8ca with anonymous volume. Probe 90960 failed compilation;
12851 passed 2/2; strengthened actual failure-cause check 20750 passed 2/2
with zero skips/errors/failures (XML 46776), probe SHA
079726222f5c02771d67eef150c3ce85fd2f0d732a09530206d089123954a51f.
Port collision run 15603c67-f7a7-47c5-9a0b-155129842ee4 (actual bind error),
readiness run 6074f79a-2427-4d5f-83d2-3be9f5695809 (actual log timeout):
two create attempts each, all four containers and anonymous volumes absent
before defensive finally cleanup, neighbor remained running, networks absent
after native close. No labeled probe containers remain. D2 RETIRE for these
normal failure mechanisms; no daemon-loss or host crash claim. Removed
temporary probe and CdcOwnedResources/hooks; native close remains.

A–D affected regression 71668 reached the tests but failed Checkstyle for
one lambda's formatting; corrected without suppression. Final 58277
exited 0, 182 tasks (7 executed, 175 up-to-date), ordinary Kubernetes
177, manifest 27, dependencies 47 and Query 385, no failures/errors/skips.
H uses one OCI path, not a 900-KiB selection. Builder publishes only JSON
and checksum; standard Local and Risk verifier use the same init component.
Native preflight builds a pinned BusyBox image from captured validated bytes
and binds the selected artifact SHA to the existing build receipt.
Historical generated manifests remain unmodified. Final H regression 87802
exited 0, 181 tasks (19 executed, 162 up-to-date); Kubernetes ordinary 176,
manifest 27 and builder 11, no failures/errors/skips (readback 47465).
Native Docker probe 60651 exposed non-root payload traversal failure;
explicit 0755 directory fixed it. Final probe 29472 passed with 0644
root-owned payload files, read-only image, non-root UID/GID 10001, no caps
and no network: approved 541137 bytes SHA 3107a01e84724fc0742b6648ceeb158409d7bea69f2179a5a35769613ee0295c;
synthetic oversized transport fixture 1204137 bytes SHA 013a345ae9d5aeec1c36b48eb911859b2c73029d678502c2a209d22f959bbc3e.
Both exact-byte copies and repeat init passed, wrong expected SHA and
tampered bytes rejected. Probe tags removed; temporary script removed.
This is Docker transport evidence, not a synthetic market-data approval
or live mounted-byte/Kind certification. E/F/G remain outstanding.

### A–H follow-up candidate (2026-12-09)

- Initial independent review of staged tree 6502bcc5 on dec263e4:
  Standards GO 0/0/1; Spec NO-GO 0/1/0. P1: active registry/kind-load
  renderer emitted an unresolved artifact image. P2: stale verifier README.
  Renderer now requires explicit OCI reference, rejects missing/placeholder
  references, and retains atomic output replacement. Native Kustomize contract
  RED 27704, GREEN 64131. Operational consumers and README updated.
- E: formal CDC and Kubernetes source checks now use native Git clean status
  and committed HEAD. Preserve artifact SHA, image/session and business identity.
  RED 59489/76951, GREEN 74627. This assumes exclusive stable source during
  formal verification, not detection of transient reverted changes.
- G: no current executable consumer of CDC CLI; live CDC already calls
  CdcPublicationVerifier and CdcOutboxProbe. Direct API test migration passed
  16268 before deletion. Removed CdcCommands, EvidenceFiles file adapter,
  exclusive TSV/CLI tests and fixture; preserved binary Kafka, header,
  scope and duplicate rejection coverage. Dependency CLI remains consumed
  by local resilience diagnostics. Final affected regression 97190 passed
  (182 tasks, 24 executed); XML: recovery verifier 79, dependency 46,
  Kubernetes 171 and manifest 27, zero failures/errors/skips.
  Warm Kafka HTTP session, exact physical command/event correlation and
  redelivery remain active; transport retirement requires replacement parity.
- F: two fixed insert-only publication statements and SELECT grants are
  literal PostgreSQL SQL in the existing atomic JDBC transaction.
  verifyPostgres 90425 passed (49 tasks, 14 executed). Reuse one installed
  bootstrap identity check in PublicationCatalog and MigrationExecutor,
  deleting the duplicated MigrationRunAttestation class. Preserve restricted
  connection, native Flyway history/validate, privileges and rollback checks.
  Full six-owner native Gradle runner cutover and remaining bootstrap/catalog
  retirement are not established by these changes; no task wiring change.
- Candidate not yet independently reviewed after these deltas. No canonical
  deployment, master integration, push, live CDC or formal verifyAll claim.

### Subsequent review and retirement (2026-12-09)

- Exact tree 556fe1d0: Standards GO 0/0/2, Spec NO-GO 0/1/0.
  Shared base artifact volume regression and stale dirty-source runbook
  fixed. Native base rendering RED 18095; restored three shared base
  ConfigMap definitions byte-for-byte and removed their volume sources
  only in the Local OCI component. Native base/Local/verifier 7/7 GREEN
  and manifestCheck/render contract PASS 97993. Offline staging and
  production templates already refer to removed market-data-projection
  resources (17298); no external-profile certification or migration.
- G: existing real Embedded Kafka event observation RED 3250 (old path
  interpretation), GREEN 22006 for inline command boundary. Migrated
  Kubernetes caller to one native exec with an exact argument list;
  removed tee, remote input file, echo comparison and duplicate offset
  map conversion. Keep failure-relevant host boundary/command receipts.
  Warm Kafka session remains RETAIN: actual pinned Kafka CLI gap in
  #312 receipt below (aborted-only range, no next physical position);
  retain raw record, stable commit/barrier, replay and UMD page oracles.
- F: an installed owner validates native history and no pending versions
  without redundant migrate/ACL pass; real PostgreSQL integration
  reentry, checksum, authorization and failure tests remain unchanged.
  Keep restricted connection guard and atomic SQL grant transaction.
  Existing Docker/Gradle runner wiring is unchanged; a direct owner
  Gradle task cutover needs a separate runner decision.
- Joint focused regression 84780 PASS (194 tasks, 59 executed);
  Risk/Matching verifier 69, Kubernetes 171, manifest 27, bootstrap 32,
  publications 14, migration 40, dependency PG 1, dependency 46 and
  Query 385 tests, no failures/errors/skips. H final manifest retest
  97993 PASS (33 tasks, one executed). No formal live verification claim.

## Current AMD64 and artifact-delivery results (2026-12-09)

### Follow-up source checkpoint: ff11e6e0

- Actual inventory comparison `git ls-tree -r --name-only` at 1c6cdff3
  (374 files) and ff11e6e0 (365 files): dependency-tests 32 -> 33,
  kubernetes-tests 161 -> 151, market-reference-builder 57, native 2,
  postgresql-bootstrap 27, postgresql-migration 34, recovery-evidence-verifier
  20, risk-matching-e2e-verifier 41 (latter six unchanged). Current 295 Java,
  92 *Test.java. The historical 375-file roster includes the rejected collision
  fixture. The ten removed Kubernetes paths and new CdcOwnedResources are
  already recorded below. No new permanent test class this round.
- #330 exact a88db07d/tree f53a9b17: final independent Standards GO,
  P0/P1/P2 0/0/0 (worker-6); final Spec remains unverified after worker
  revival failures. Live Risk/Kafka acceptance remains open.
- #331/#339 temporary native parity (integration 988f02bc):
  50593, one JUnit test 139.201s, 36 tasks (9 executed), temporary source SHA
  df4c62de7b8465d1046bab1e9f4b12cb0c65f918137dabfbd85bd70a34b4dd8d.
  Six restricted migrators executed native service migrate/validate/migrate;
  Risk/Account/Persistence/Query/QuickFIX/Unified history counts 1/2/2/2/2/1,
  checksums present, correct installed_by, no Runtime CREATE or history read.
  Native migration alone lacks Runtime table grants. 88324, one test 47.642s,
  36 tasks (9 executed), temporary source SHA
  ad7d9b79a938a63a9d94896aaf683c29a797a725bb1d4db7e5a8704c42ca1b3b:
  literal native SQL grants for all six owners passed the existing exact ACL
  and zero-migration reentry oracle; missing grants and excessive outbox
  UPDATE rejected, GRANT rollback verified. Native insert-only publication
  transaction rollback verified; both real CDC logins passed readiness,
  insert/update publication rejected. Container a98ff4de4f502cb82fd51eb4eebcf8261f392d4efe7ad3a59de4bb6e96b2e10f
  and volume 5ba68dcffc6fde947a0a4dbd1d60d7a575dafb5313ea869a3883e8cfd2f163c0
  confirmed absent. Temporary test removed byte-for-byte; original
  verifyPostgres 13751 PASS (49 tasks, 13 executed, 36 up-to-date).
  Runtime SQL authority and native migration are feasible, not a production
  cutover: retain run/connection attestation, fresh/history/checksum guards,
  exact ACL drift, bootstrap credential handling, transaction rollback and
  CDC readiness. Runner and gate changes require explicit approval; do not
  reintroduce rejected CI candidates or delete current oracles.
- #332 previous dual-reviewed f4186760 source slice integrated as d1d94223
  (all six preimages and postimages identical; no CI changes). 98041 PASS
  (34 tasks, 5 executed). #329 2eab3b16 preimages differ in five paths;
  do not blindly cherry-pick.
- #332 ff11e6e0/tree f162f262: native shared Kustomize component replaces
  duplicate delivery wiring across Matching, Risk, Query and verifier Job;
  require independently approved immutable session SHA and sha256sum on
  copied bytes. RED22977, GREEN38912. Actual builder temporary fixture with
  7000 synthetic unsupported symbols builds twice identically, valid
  Local 5/400 artifact 1506631 bytes, SHA
  09b1b2e50c03e3be384391f2ebac6040d9bd898d4ea1126fbbc7934f7490bdc2.
  20908 PASS, temporary test SHA
  ee710fc25d95072c7343f845cd0c191b3675b2f7871efe00d3f9ddaea7292f21.
  Native AMD64 build5314 from builder-generated Containerfile and payload;
  image 9d6bbe9728b8ae1c91fa0037cfdcf05a03499aef526423109b7b7555c87a15a1.
  Native rendered commands identical across four workloads (29711).
  Docker-only exact command52779: correct approval exit0 and identical
  bytes/checksum, wrong approval exit1, tampered bytes exit1. Non-root,
  read-only root, no network, dropped caps; no Kind. Removed temporary
  builder test, owned image and files; no run-labeled containers remain.
  19537 static failure (one 101-character test line) corrected;
  final11872 PASS (182 tasks, 6 executed, 176 up-to-date); 221 ordinary and
  28 manifest fresh, builder13/shared7 up-to-date, zero failures/errors/skips.
  Candidate adds 57/-19 lines (9 files); no CI/gate wiring changes.
  New independent dual review not yet received; worker wake blocked by
  PRIME_TRANSFER_IN_PROGRESS. Optional overlay is not automatic oversized
  selection: KubernetesInput, active workload/Job selection, approved image
  reference, mounted workload acceptance and actual Fresh Local remain open.
  Do not retire ArtifactDeliveryPlanner or historical manifests yet.
- LLVM installed 21.1.8; no 21.1.6 found in owned build/tools/native paths.
  Native source inputs unchanged versus cdfad72e; retain its historical
  pinned 33-TU evidence, not a fresh final-source clang-tidy certification.
- #327/#328 CLOSED; #329--#340 OPEN at graph check. #333 depends on
  #329/#310/#325; #334 on #330/#312; #335/#336 on #331; #337 on #335/#336;
  #338 on #337; #339 on #338; #340 on #333/#334/#337/#339/#332/#314/#286.
  No formal Fresh Kind campaign started. No master merge or push.

- #328: `linux/amd64` is the sole required runtime architecture. Docker
  29.9.2 and containerd/CRI 2.3.1 from the pinned Kind node image were
  exercised in isolated Docker-only content probes (99453, 91062), without
  creating a Kind cluster. The local-path-helper and Redis archives imported
  with explicit AMD64 selection; CRI tag/config-ID queries returned exactly
  the archive config SHA-256 and linux/amd64 platform. Missing content was
  rejected. With `--digests`, native imports created new index aliases;
  bare selected-manifest digest and repository@selected-manifest lookups
  both failed despite the correct image being present. Thus direct
  `crictl inspecti` substitution is not equivalent to the current actual
  Pod imageID resolver. This observation is historical; the subsequent user
  scope amendment below delegates format interpretation to native tools. Do not
  require ARM64 materialization or launch an additional cluster. Both
  owned containers and temporary archives/probe source were removed.
- #332: `8967a46c643a91b0c37df42ada91787c7152fbf4` changes Local's default
  input to validated JSON plus its sibling checksum. Existing explicitly
  selected historical manifests remain supported. The approved Local
  JSON is 541137 bytes, SHA-256
  `3107a01e84724fc0742b6648ceeb158409d7bea69f2179a5a35769613ee0295c`.
  Native `kubectl kustomize` reproduced these exact bytes and the 65-byte
  checksum file. The legacy manifest embeds the identical JSON and the
  same checksum without its final newline; loaders trim the checksum.
  RED 7028, GREEN 63856/70186/90593; final 250 ordinary Kubernetes and
  28 manifest tests, 13 builder and 7 shared contract results (latter two
  up-to-date), zero failures/errors/skips, staticAnalysis PASS. The
  one-time old/new assertion was removed from the permanent regression;
  the remaining test asserts current byte/day/hash/snapshot and rejection
  contracts. Six files +87/-4, an expand step, not a net deletion or
  deployed parity claim. Actual mounted ConfigMap and oversized OCI
  parity are still required before retiring the YAML planner. Historical
  approved files were not modified. Staging merge `1c197e1c`.
- At the historical checkpoint, #327 was OPEN with no native blockers
  after five minutes of independent work, while the reviewer workers
  remain failed. Do not revive rejected CI changes or claim independent
  review from a prime self-review. #328/#332 remain OPEN, dependent on
  #327. The preparatory slices do not waive those blocking edges.

## User-approved OCI retirement (2026-12-09)

The user explicitly narrowed #328 to AMD64 and approved removal of private
OCI interpretation and synthetic execution probes. Commit `f8f4cc8e` removes
all three private parsers and their exclusive tests, probe Pods and probe-only
memory/diagnostic branches. At that historical checkpoint, CRI worker ID and
business Pod imageID comparisons still remained. Later `e7a5e50c` removes those
checks and three exclusive report upload paths. Native AMD64 build/pull/export,
fixed verification-local and IfNotPresent replace the former image policy.
No raw OCI format or per-worker identity parity requirement remains. Preserve
source/ownership and the Matching session digest; prove actual workloads in
the one Fresh Local campaign, not an additional image certification cluster.
Source commit +75/-933 across 16 files, including eight documentation lines;
code/test net reduction 866 lines. Session 61076 was a missing-method compile
RED, not a behavioral mutation. Session 46749 passed 228 Kubernetes and 28
manifest tests, zero failures/errors/skips, staticAnalysis PASS. The live
single Fresh Kind campaign and independent reviews remain UNVERIFIED. The
earlier OCI retention entries and native alias experiments are historical;
they no longer prohibit this explicitly approved retirement.

## Decision language

- `KEEP`: a current-source positive/negative business, identity, lifecycle,
  durability or security assertion with a named consumer; reduce only after a
  stronger independent replacement exists.
- `REDUCE`: remove duplicate entrypoints or artifacts, **not** the retained
  contract. Migrate all CLI/Gradle/Docker/CI/Kustomize/fixture/docs callers
  together, then exercise the public behavior seam.
- `RETIRE-AFTER`: proposed retirement with explicit blocking issue; deletion
  **not yet authorized**.
- `CANDIDATE`: suspected one-time or duplicate-only code/test; original contract,
  source consumers and native same-source negative parity must still be proven.
- `BLOCKED`: native parity currently incomplete; protect the existing oracle.
- `HOLD`: inventoried source with no independently approved deletion decision.

## Cross-module execution/consumer obligations

| Owner | Observed current consumer seam | Scope / disposition |
|---|---|---|
| `dependency-tests` (33 files) | verifyCdc, verifyPostgres, verifyDependencies; real PostgreSQL/Kafka/Connect | RETAIN current CDC durable Observation/ACK, RF1/RF3, source/identity/privilege; remove obsolete adapter-only evidence after negative parity (#327/#339) |
| `kubernetes-tests` (161 historical files) | verifyKubernetes, manifestCheck, verifyAll, local image/Docker builds, CI | REDUCE OCI/Kind/receipt layers (#328/#329/#333); RETAIN Pod/node/UID/OOM, leased ownership, FIX, Kafka and actual workload/privilege oracles |
| `market-reference-builder` (57 files) | MarketReferenceBuilderMain and immutable TWSE/TPEx artifact inputs | RETAIN feed normalization/SHA/routing; RETIRE YAML deployment planner only after mounted-byte and >900KiB native OCI/Kustomize proof (#332) |
| `native` (2 files, historical) | clang-tidy structured result, native CMake capacity argument verification | #308 CLOSED on historical pinned LLVM 21.1.6 source-equivalent diagnostics; final source certification remains outstanding |
| `postgresql-bootstrap` (27 files) | PostgresBootstrapMain, SQL and CDC publication JavaExec; Docker Flyway runner | REDUCE to SQL/psql-owned bootstrap/publications (#338/#339); RETAIN authenticated roles, rollback, source/run identity and privileges |
| `postgresql-migration` (34 files) | PostgresOwnerMigrationMain; run-flyway, 6 owner jobs, test/CI owners | MIGRATE Risk/Account -> Query/Persistence/QuickFIX/UMD, THEN retire dispatcher; RETAIN fresh Flyway history/checksum/grant negative (#331/#335/#336/#337) |
| `recovery-evidence-verifier` (20 files) | CdcPublicationVerifier and recovery CLI/domain checks; dependency tests | RETAIN Kafka transaction/ACK/observation/replay proof; retire redundant JSON verdict/transport only with current seam parity (#311/#312/#334) |
| `risk-matching-e2e-verifier` (41 files) | Dockerfile/runner, Kubernetes Job/pods, Gradle observers, raw Kafka witness | REDUCE generic CLI/arguments/dead JSON receipts; RETAIN genuine gRPC Risk admission -> committed matching.commands bytes/partition negatives (#330/#334) |

Inventory total: **375 files**, **305 Java files**, **99 `*Test.java` files**, eight tool modules. These counts include the new #327 Docker collision regression at `6740524c`.


## Verified deletions / reductions versus unproven ones

| Change and local commit | Original behavior / actual consumer | Replacement and proof | Status |
|---|---|---|---|
| `6c292623`: two Python files (248 + 111 = 359 lines) deleted; entire six-file commit +48/-400, net -352 | Focused `ci-business-kind` host sampler, CSV/stage protocol and diagnostic capture | Native `timeout`, `docker info/system df`, `df/free/vmstat`, plain CI artifact; isolated source-run-body healthy/nonzero/timeout/pressure/missing/hung cases; actual Hosted CI still unknown | OBSERVED source; Hosted UNVERIFIED |
| `79f839b4`: retire two generated helper/platform JSON receipts | `KubernetesImages.loadAndProbe` was sole emitter; no tracked reader | Historical checkpoint retained image identities and worker/Pod checks; superseded by `e7a5e50c`. Keep native import diagnostics and actual business checks | OBSERVED historical reduction |
| `8f050514` + `1c6cdff3`: remove unused single-account FIX credential factory and obsolete Javadoc | No remaining current caller needed the one-account overload | Current two/three-account FIX credential tests and Kubernetes public scenario remain; 243/243 JUnit and static PASS on `1c6cdff3` | OBSERVED |
| `5b60c01b`: remove historical patch-name assertion | Old filename was not an authoritative manifest contract | Rendered five Matching Lease identities must match RBAC and live resources; `manifestCheck` PASS | OBSERVED |
| `861377aa`: retire duplicate Matching Event verdicts | Overlap with retained durable Kafka/domain observation | Keep raw record/topic/partition/binary witness and fail-closed current CLI tests | OBSERVED slice, #312/#334 still blocked |
| `1c65df16` + `022a9a08`: reduce duplicate memory receipts | Multiple Local memory JSON reports without independent consumer | Keep post-measurement node/Pod/UID/peak RSS/cgroup/OOM evidence; integration `1c6cdff3` focused non-live `LocalMemory*` tests 22/22, zero failures/errors/skips (session 91746); actual live peak provenance not finally certified | PARTIAL #310 |
| `6740524c`: historical CDC collision fixture candidate | Predicted Docker command modifier, passed even without actual retry | Historical candidate tested occupied bind, exhaustion, cleanup and restart | REVERTED by `0d979832`; not current acceptance or an outstanding approval |
| `9d740ee8`: historical bounded mandatory CI preflight candidate | `docker context show`/`docker info` could hang before Gradle | Historical candidate used native `timeout` | REVERTED by `0d979832`; original preflight preserved; Hosted UNVERIFIED |

### Historical CDC cleanup experiment (reverted source)

The create hook captures each exact Kafka/Connect ID before Docker start,
checks run ownership and image-specific declared mount destinations, then
checks exact container, volume and network absence. Successful PostgreSQL
volumes remain separately checked. External occupied sockets remain bound.
An intentional omission of the data mount produced two assertion failures
in the two exhaustion cases (session 70814); no resources were deliberately
leaked. Restored and strengthened source passed all four real Docker cases
in session 65793 (zero skips, failures or errors, 57.222 s JUnit).
Both runs used the existing `cdcPortTest --no-configuration-cache` command.
Default `cdcPortTest` failed configuration-cache serialization of
`ownerConfiguration()` (session 15972). Default static analysis also
failed evaluating a SpotBugs `onlyIf` predicate (session 79316);
the no-cache diagnostic static analysis and manifest check passed
(session 54705), with existing missing `lombok.NonNull` diagnostics.
No-cache execution is diagnostic evidence, not default gate certification.
No CI or Gate wiring changes are approved by this receipt.

### Current-contract tests that MUST NOT be mistaken for transition-only tests

| Test/current fixture | Live obligation | Removal decision |
|---|---|---|
| `OutboxCdcIntegrationTest`, `RiskCdcObserverTransportGateTest` | Real PostgreSQL→Debezium→Kafka durable observation, conflict rejection and recovery | KEEP; rejected collision fixture is absent |
| `KafkaTransactionalFencingL2Test` | Aborted/committed visibility, fencing and deterministic replay; a variable called `obsolete` is a scenario datum | KEEP |
| `PostgresMigrationIntegrationTest`, `PostgresBootstrapIntegrationTest`, `PostgresPublicationsIntegrationTest` | Current V1 fresh migrate, history/checksum, authenticated restricted runtime, grants and rollback | KEEP; remove only historic upgrade-chain tests after separate parity |
| `ManifestSchemaTest.localUnifiedMarketDataRetiresOnlyMarketDataApplicationAndCdcResources` | Present-tense **negative resource absence** and current UMD workload policy | KEEP or replace with stronger exact rendered inventory; never simply delete by name |
| `RestingBuyProfileTest` retired name/PDB checks | Current Local deployment must not reintroduce Redis/obsolete streamer services | KEEP or consolidate only with strict current-resource negative test |
| `KubernetesQueryPolicyReplacement` | Reject retired bearer tokens and Pod UIDs across policy rotation | KEEP, security oracle |
| `KubernetesMatchingRecovery`/`RestingBuyKubernetesTest` SQL helper named `legacy` | Current real business state/commit and recovery SQL, not merely old version migration | KEEP pending verified seam consolidation |
| `KubernetesImageIndexTest`, `KubernetesImageArchiveTest`, `KubernetesImageAttachmentDiagnosticTest` | Historical private OCI interpretation checks | RETIRED per revised #328; native tools own OCI content integrity |
| `KubernetesSettings` retired-property negatives | Fail-closed `kubernetesRetain`, wrong profile, scope, source and forbidden cluster adoption | KEEP |

### Candidate transition/adapter retirement checklist (none may be deleted without all cells)

| Candidate | Original contract and active callsites | Replacement current public seam | Required positive / consequential negative | Blocker |
|---|---|---|---|---|
| Private OCI index/attachment walker and parser-only JUnit fixtures | Former private `ctr` content resolver and archive parser | Native AMD64 Docker export / kind import and actual workload behavior | Source removal observed; actual deployed behavior deferred to #333/#340 single campaign | #328 source, #333/#340 live |
| Duplicate Kind lifecycle/coordinator layers | `KindEnvironment`, `VerificationRun/Workspace/Resources`, `OwnedKindCluster`, exact `kubectl` identity/teardown | One native run-owned `kind`/`kubectl` campaign via existing JUnit and Gradle | Original UID retained; foreign/same-name cluster, interrupted startup, wrong context, cleanup failure fail-closed | #329, #333 |
| Risk admission verifier CLI, duplicate argument/receipt adapters | `deploy/docker/Dockerfile.risk-matching-e2e-verifier`, `run-risk-matching-e2e-verifier`, Kubernetes verification Job, Gradle app | Actual Risk gRPC acceptance/rejection and committed raw Kafka bytes/partition/session JUnit | Normal command, duplicate, timeout, wrong key/partition/session, missing record, broker outage | #330, #334 |
| Risk/Account private Flyway dispatcher | `PostgresOwnerMigrationMain`, `run-flyway`, service jobs, credentials, migration tests | Gradle native service Flyway migrate/validate and existing SQL on authenticated PG | Fresh migrate/checksum/reentry, partial migration, role/grant/PUBLIC leak failure; CDC untouched | #331 |
| Query/Persistence and QuickFIX/UMD private migration path | Same Docker runner, `deploy/k8s/base/flyway-jobs.yaml`, Kustomize, tests | Same native Flyway interface for all 6 owners | Six current fresh V1 schemas and exact DDL/privilege constraints; incorrect DSN/role/version failures | #335/#336/#337 |
| Java bootstrap policy/catalog | `postgresql-bootstrap` installDist, initialization Job, exact run source checks | SQL/psql roles/db/schema bootstrap from isolated run owner | Fresh SCRAM/role/cluster identity, forbidden membership/PUBLIC/privileged fallback/partial rollback | #338 |
| Java CDC publication provisioning/readiness | `PostgresPublicationsMain/ReadinessMain`, connector and deploy init Job | PostgreSQL SQL catalog/psql + real Debezium | Risk+Account insert-only, authenticated SELECT and refusal when publication/privileges wrong; Observation-before-ACK | #339 |
| Market Reference YAML distribution builder only | approved TWSE/TPEx inputs, builder Gradle and Local Kustomize artifact | Immutable pinned OCI/Kustomize resource with exact mounted bytes | Daily SHA identity, 5×≤400 routing, tamper/missing/>900KiB mount parity, rollback refusal | #332 |
| Matching event/snapshot CLI wrappers and duplicated JSON success receipts | `observeMarketDataSnapshot`, `observeMarketDataRecovery`, matching-event observer Pods, Kafka internal transport | Kafka CLI read_committed + minimal current Kafka/UMD JUnit domain oracle | Aborted event, wrong offset/partition/session, reconnect/replay, no-visible-change progress | #312/#330/#334 |
| Transition-only historic DB upgrade-chain tests | Historical V2→Vn migration steps absent from fresh V1 | Current Flyway fresh schema/history/checksum and runtime grant negative tests | Genuine current `verifyPostgres`, intentional checksum drift/role denial/rollback | #331/#335/#336/#337 |

## Source-to-issue reconciliation notes (#301–#313)

| Ticket | GitHub source receipt (not automatically in this branch) | Current-source evidence / remaining condition |
|---|---|---|
| #301 CLOSED | source-only baseline `6c4dbf60`, no extra inventory framework | This ledger rechecks actual tools, Gradle, deploy and CI consumers; baseline issue closure does not certify final tree |
| #302 CLOSED | isolated CDC `08552036` (not ancestor) | `OutboxCdcIntegrationTest` and original `verifyCdc` survive; restored source `48eaf9bd` passed actual CDC 8/8 and recovery 80/80, ordinary 47/47 up-to-date; original branch is not merged |
| #303 CLOSED | original `314f37db` (not ancestor), effective `44bce74c` | Current `CdcRunEvidence` removes obsolete Market Data projection paths but preserves active source identity and cleanup; current source-specific fail-closed fingerprint observed |
| #304 CLOSED | original `1b219654`/`95a70518` (not ancestors), effective `14bd6c37` | `KubernetesProfile.riskCommand` and Kustomize overlay in current source; rendered resource assertions retained |
| #305 CLOSED | original `ebb5b7f2`/`18b591ff` (not ancestors), effective `14bd6c37` | Local exact rendered resources and `RestingBuyProfileTest` retained; no new deploy overlay parser |
| #306 CLOSED | original `85f2e2b0` (not ancestor), effective `14bd6c37` | Native overlay is current resource selector; rendered Local positive/negative manifest tests remain |
| #307 CLOSED | original `06cab406`/`e8828bee` (not ancestors), effective `feee6584`/`44bce74c` | Current `KubernetesSource` excludes retired services but rejects missing current effective input files; source-scoped tests remain |
| #308 CLOSED | current `cdfad72e`, older `43e6e9cd` | Pinned LLVM **21.1.6** same-input parity OBSERVED: 33/33 TUs, identical 281 emissions/194 sites. Independent source GO; Hosted acceptance explicitly waived, execution UNVERIFIED. |
| #309 CLOSED | spec branch `08552036`, current equivalent `6c292623` | Python host sampler and exclusive test gone; reviewed diagnostic and mandatory gate behavior unchanged. The YAML was byte-identical at the restoration checkpoint; `e7a5e50c` subsequently removed only three retired OCI report upload paths. Seven local diagnostic cases; hung original preflight required external test guard; Hosted UNVERIFIED |
| #310 OPEN | current `1c65df16`/`022a9a08` | cgroup/RSS/Pod UID peak provenance retained; complete final live cluster inventory proof not yet certified |
| #311 CLOSED | spec branch `7b5dd200` (not ancestor), effective `c11d4845`; `861377aa` is separate Matching verdict reduction | Duplicate CDC report readers and Matching verdict receipts reduced; raw Kafka/CDC semantic oracles remain active |
| #312 OPEN | current `6fb72fe7`, spec branch `15dc6379` | Existing observer tests 8/8 PASS on integration (41166) and after retiring temporary CLI probe (8340). RETAIN DOMAIN ORACLE: actual Kafka 4.4.0 console consumer timed out with zero messages and exit 0 for aborted-only range, while observer returned zero records with next physical offset 2. Full leader-failover/headers/CLI parity remains UNVERIFIED. |
| #313 CLOSED | original `8f0e0ad5` (not ancestor), effective `1618b265` | `PinnedManifestTools` source has no substantive diff against original receipt; pinned hash/identity tests remain active, final Hosted tool parity not inferred |

## Remaining verification and dependency frontier

`#327` closed at reviewed staging `80b5b12b` with independent dual GO.
The original CDC gate and diagnostic source-body checks were revalidated
after the user-rejected candidates were removed. Whole-job hung preflight
behavior and Hosted execution remain UNVERIFIED. Do not reintroduce the
rejected changes or claim Hosted PASS without a real run.
#328/#329/#330/#331/#332 are eligible. #333 additionally requires
#328/#329/#310/#325; #334 requires #330/#312; #335/#336 require #331; #337
requires #335/#336; #338 requires #337; #339 requires #338. #340 requires
#328/#333/#334/#337/#339/#332/#314/#286. One new isolated run-owned Fresh
Kind cluster must cover the full shared Local campaign, never one per gate.
Neither `verifyAll` nor Hosted/one-Kind certification is implied
by the focused tests recorded here. No master merge until all have real proof.

## Fixed-source CDC and Native evidence (2026-12-09)

Tested clean staging `a2ed40d2ded70071936931b97dbef06ce0c3652f`.
No CI or Gate changes in this evidence-only update.

- `env KAFKA_OPTS=-XX:NativeMemoryTracking=summary ./gradlew --no-configuration-cache verifyCdc`: session 79992, 7m18s, 8 recovery + 4 actual Docker collision + 46 ordinary tests, zero failures/errors/skips; 35 tasks (3 executed, 32 up-to-date). Default configuration-cache failures remain unresolved; not default/Hosted certification.
- LLVM 21.1.6 wheel SHA-256 `685e549e80461afb0f0c420ecfd0427e8bf38b927e989bdfee49dab4a9794cd1`; upstream runner SHA-256 `2b2bacf525daba5ab183f98fdbd0f21df8bb421e15d938b2245180944186fc73`; compile DB SHA-256 `82054564e58585eab51c6a014fadce65682cdb44822345b9fa29b21c19ee50d4` unchanged. Python 3.14.4/PyYAML 6.0.3 local environment, not exact Hosted Python environment.
- Pinned structured analysis (65037) and same-invocation stdout/YAML parity (14509) both exit 0; 33/33 tracked TUs, old and new diagnostic multisets equal at 281 emissions/194 sites, zero missing/new/excess occurrences. Historical parser from `62eff0bb`; tracked C++ and analyzer policy diff empty. Missing tracked TU, missing export and non-advisory diagnostic all rejected. No suppression added. Keep minimal compile-scope/exit/diagnostic adapter; no new report framework. Hosted and independent #308 final reviews remain unverified.
- Focused CTest (24578) 248/248, excluding Rdkafka CppApi/Driver broker tests, no skips/failures; not full CTest.
- Same Native CppApi broker selection (69549) first failed 6/6, including coordinator load/seek errors. Docker logs showed coordinator could not reach advertised loopback inside initial bridge fixture. Corrected private broker internal/external listener split only (fresh topics, same pinned Kafka image/librdkafka 2.14.2, no tracked change), reran all six (78696) 6/6 PASS, 31.60s, no skips. Both exact container IDs and all six anonymous volume names verified absent. Remaining Driver requires isolated Kubernetes Lease and five-partition topics; full 255-test CTest still BLOCKED pending formal fixture.
- Historical #327 state: `6740524c` added `cdcPortTest` to `verifyCdc` and `9d740ee8` changed workflow preflight. Both candidates have since been explicitly rejected and reverted; no approval is pending. No single Fresh Kind campaign started; no master merge or push.
- Independent #308 Standards and Spec source/parity GO; overall Hosted acceptance NO-GO. Addressed evidence P2: old adapter 193 lines -> current 190 (net -3), complexity reduction is native structured diagnostics replacing stdout regex and duplicate fingerprints, not a large LOC reduction. `cdfad72e` already belongs to integration ancestry; no new workflow change. Separate pinned-runner fault test on clean `fc53d1db`: delegated `--list-checks` to actual LLVM, injected exit 17 for one selected TU and stubbed other child invocations; runner reached 33/33, merged export, exited 1, adapter exited 1 (38626), proving no false successful report on child failure. This was fault injection, not a second real analysis run. Hosted remains UNVERIFIED. Local default-cache setting in user Gradle properties is true; repository root has no gradle.properties; unchanged.

## Default Gradle gate revalidation and Hosted decision (2026-12-09)

Source: clean staging `7c5a2c214da5c1cda78dfd74c248c4169c69cd5a`.
The user commented out their global configuration-cache property; the
repository and Gate wiring were not changed in this revalidation.

- `env KAFKA_OPTS=-XX:NativeMemoryTracking=summary ./gradlew verifyCdc --no-daemon`:
  session 62715, exit 0, 7m49s, 35 tasks (2 executed, 33 up-to-date).
  Fresh JUnit XML: CDC 8/8 (394.451s), real collision 4/4 (64.740s).
  Ordinary test task up-to-date: 46/46 retained current task results.
  All three suites: zero failures, errors or skips.
- `./gradlew staticAnalysis manifestCheck --no-daemon`: session 26432,
  exit 0, 13s, 179 tasks (1 executed, 178 up-to-date).
  Fresh manifest JUnit XML: 28/28, zero failures, errors or skips.
  Static analysis up-to-date; no configuration-cache override used.
- Hosted CI: user explicitly waived the requirement to wait for a Hosted
  run and authorized proceeding as though its acceptance gate passed.
  Actual Hosted execution remains UNVERIFIED; no fabricated PASS receipt.
  This did not authorize either CI candidate (`6740524c`, `9d740ee8`),
  nor waive independent ACs, formal Local gates or certification.

## Independent ready slices (2026-12-09)

- #308 CLOSED after user Hosted acceptance waiver. Verified `cdfad72e`
  ancestry and no relevant actual Native source, LLVM policy, workflow or
  tool changes between pinned parity source `a2ed40d2` and `1c6cdff3`.
  Full Driver/Local certification is not claimed.
- #310 integration-only commit `06682905d33579957dd814dc0f45409a581be032`,
  five files +140/-45. RED 66793: 21 tests, two failures from changed
  individual limit and equal-total declaration swap after measurement.
  GREEN 32000: 244/244 ordinary Kubernetes tests (54 suites), 28/28
  manifest tests, zero failures/errors/skips, staticAnalysis PASS.
  Both independent final source reviews GO (P0/P1/P2=0/0/0).
  Reconciles Pod identity/phase, ownership, restart/runtime identity and
  individual normalized request/limit declarations across all inventories.
  A completed Pod must also appear in the independent global list.
  No new report framework or global cap. Retain live cgroup/RSS/OOM,
  exact teardown and post-measurement inventory as formal campaign
  requirements; #310 remains OPEN (not yet live certified).
- #312 integration-only commit `686e29ef022bad6e5732459423b079e89403c31b`,
  eight files +239/-22. Actual Kafka 4.2.1 pending offset transaction RED
  80270; stable API rejects a missing position (7176 exposed the wrong
  expected failure message); focused GREEN 60400. No deprecated metadata
  constructor: actual manually assigned consumer supplies group metadata.
  HTTP marker RED 5267, focused GREEN 21297. Only stable unavailability
  in the existing inter-wave 30s drain budget is retryable; other errors
  remain fatal. Exact unique failed port-forward log per attempt,
  successful resource cleanup before status classification, and
  suppressed cleanup errors fail closed. Intermediate 7133 (Checkstyle)
  and 96439 (missing import) failed; corrected final 37147 exit 0.
  Verifier 65/65, Kubernetes 247/247, manifest 28/28 (340 total), zero
  failures/errors/skips; staticAnalysis PASS, 182 tasks (11 executed,
  171 up-to-date); independent focused source reviews GO 0/0/0.
  Kafka 4.2.1 dependency Unsafe warning remains, not suppressed.
  `RETAIN DOMAIN ORACLE`: CLI 4.4 earlier physical progress gap stands;
  actual raw Kafka headers, command-topic instance fencing and real
  leader failover are UNVERIFIED. #312 remains OPEN; no new observer.

### Commit provenance and Java diagnostic repair (2026-12-09)

- The user authorized repairing the overlong #310 commit body. Only the
  two unpublished integration-tail commits were replayed; their authors,
  source trees and base remained unchanged. Original execution receipts
  above still refer to the original SHAs, not newly executed tests.
  - #310: `06682905d33579957dd814dc0f45409a581be032` →
    `db85dc143d65d699b6c89e6a78ae8ed7c152c82d`;
    identical tree `061084a9249578b2b3f4ff85a730c5ef2df1d9f1`.
  - #312: `686e29ef022bad6e5732459423b079e89403c31b` →
    `0ab2c06ef8f674e06da93301f50485697c305ddc`;
    identical tree `2619fc67952122ad329e0516a6bb6af5b9af27de`.
- Baseline integration staticAnalysis session 76315: exit 0, 178/178
  executed; pgjdbc missing annotations, Kafka deprecated close, and
  SpotBugs missing Hikari health-check class were actual diagnostics.
- Integration-only diagnostic repairs: `97f03389` (pgjdbc compile-only
  metadata), `8f72beb5` (equivalent Kafka CloseOptions),
  `4ab62573` (Hikari optional provided API, testCompileClasspath only).
  Final tree `923e088cc3d3d1159f7d6a61c8902a55748564a3` exactly matches the
  validated six-file diff (+12/-4); no runtime locks, CI or analyzer
  wiring changed. Independent Standards/Spec GO (0/0/0 each).
- Session 13892: actual migration ordinary test 1/1, QuickFIX 317/317,
  focused main quality tasks PASS. Session 81665: actual UMD 53/53,
  root staticAnalysis PASS (82 executed, 97 up-to-date), zero failures,
  errors or skips in the three module test runs. Retained full output shows
  all three targeted diagnostics absent. Third-party Unsafe and native
  access warnings remain visible. No formal gate/certification claimed.

- #312 command-topic instance fencing: integration-only `ddb1012f`,
  tree `8a471219242a035df8081a036cfff70886ff1d0e`, three files +165/-30.
  Actual RED 10326 accepted a same-name/same-count replacement UUID.
  GREEN 44592: actual 340/340 and both quality/manifest gates PASS.
  Final test-only split (78681): 66/66 verifier, 28/28 manifest executed,
  247/247 Kubernetes up-to-date; 341 total, no failures/errors/skips.
  Standards GO 0/0/0, Spec GO 0/0/1: between-call replacement tested,
  mid-call injection UNVERIFIED. Both metadata fences share original
  query budget for command positions/barriers; fatal replacement never
  receives Retry-After. No HTTP/CI setting changed. Raw header and
  multi-broker leader failover evidence remain open.

- #312 supplemental integration-only candidate `1bd97be7ca03e1dfdde5427af2f944951e0df374`,
  tree `60b90fdd1ab8f6d030c6981b3128a242ee24259d`, one test file +124/-0.
  Combined KRaft controller fixture failed before the data-leader proof.
  Native TestKit 4.2.1 uses three data brokers, one independent controller,
  RF3/minISR2 and disabled controlled shutdown. Initial 49709 failed on
  stale observer metadata timeout after election. Final source validates
  both topic UUIDs, all ten partitions, actual leader loss, ISR2,
  aborted-only physical progress, key/value hashes and exact page replay.
  First successful recovered snapshot must match immediately; only
  transient metadata errors and leader/ISR readiness are polled.
  Session 50318: verifier 67/67 and manifest 28/28, no failures/errors/skips,
  root staticAnalysis PASS, 181 tasks (7 executed, 174 up-to-date).
  Test-only source blob `1e417cd2f902f39d4b2f07350fa7c7aea8ff71d0`.
- Temporary same-broker header/CLI probe 33088 PASS 1/1; probe blob
  `e16bdbe72dca378e9253e945fe5c448c7eac4d18`. Pinned official 4.4.0 CLI
  against embedded 4.2.1 verified equal full output before/after actual
  data-leader failure (766 bytes, SHA256
  `f365deda0df13e0fe574986eab464f1ce7822edfa02dbcb02df2ceb767c75fbf`).
  Native Consumer distinguished null from literal `__SM_NULL__` header,
  but both CLI header-only lines were identical (44 bytes, SHA256
  `5f0d0c00d8e408fdacde442a6174bf622a0f86011ced17da968153b6c68a9826`).
  Observer page remained equal, nextOffset=3 for two committed records.
  All three CLI reads exit 0. Removed the temporary probe; exact owner
  container/volume queries empty, final 77823 exit 0 with 67+28 actual
  tests and unchanged staticAnalysis inputs. No permanent comparison suite.
- #312 RETAIN DOMAIN ORACLE decision supported by the physical-progress
  counterexample and ambiguous native header formatting. Current and old
  observer do not expose Kafka transport headers; the decoded protobuf
  header is not equivalent. Full fault-time classification, arbitrary
  transport-header identity at the existing observer interface and pinned
  4.4.0 broker certification remain UNVERIFIED. Exact final independent
  Standards/Spec review is blocked by reviewer wake failure; do not
  treat previous fixture review as approval. #312 stays OPEN. Evidence:
  https://github.com/WenHsuanYu/SimpleMatch/issues/312#issuecomment-7540804591

- Fresh source reconciliation, 2026-12-09: master remains
  `62eff0bb2e668e8899e70de252788ac502897b94`, 35 ahead with the same three
  unrelated WIP paths; no writes. #285 CLOSED, #327 native blockers empty,
  #340 still has eight OPEN blockers. Current Flyway migrations are six
  V1 baselines plus four V2 source-pin migrations, not obsolete upgrade
  chains. Retain the six service migration-test classes for current
  schema, business constraints and reentry; retain
  PostgresMigrationIntegrationTest.pendingVersionCannotRunAgainstPreviouslyInstalledOwner
  and its fixture because rejection of a newly pending version against
  an already-installed owner remains a live fail-closed policy in
  MigrationExecutor.requireCurrentHistory. Do not misclassify these
  as transition-only. Full source-aligned PG gate remains outstanding.
  CI candidates `6740524c` and `9d740ee8` have since been rejected and
  reverted by `0d979832`; earlier evidence cannot certify restored source.

## Complete tracked-file roster

### Reconciliation checkpoint (2026-12-09)

The historical 375 rows comprise 374 baseline files and the subsequently
reverted collision fixture. Exact Git tree reconciliation against
`8be03224d738d725cdf893f4d450e6aa0d89dbb6` yields 364 present paths:
309 baseline-unchanged, 55 modified, and 11 historical paths absent
(including the reverted fixture). There are no additional tracked paths
outside this historical roster on that tree. The last column is an observed
source state, not proof of behavioral equivalence or deletion approval.
Separate CDC integration candidate `988f02bc` adds CdcOwnedResources.java;
it is not integrated into this staging snapshot.

| Slice / source | Removed or replaced behavior; remaining contract | Source-aligned evidence and gap |
|---|---|---|
| #327 supplemental, integration `4aad0d08` + `988f02bc` | Observe actual container-create ID and named anonymous mounts; native close then exact absence of IDs, volumes and network; retire duplicate successful-only cleanup checks. Wait for every parallel startup attempt even on failure; capture network before first create. Retain fixed loopback endpoints, three attempts, foreign-resource isolation and CDC domain checks. | Temporary native cdcTest sessions 54209/46024 each 4/4; final 94866 2/2 real RF3 exhaustion and first-create failure/network ownership; all temporary methods/accessors removed. 12818 ordinary tests and scoped static tasks exit 0; existing missing lombok.NonNull diagnostic retained. Exact source/tree and original probe hashes recorded in #327 evidence; final independent reviews and full source-frozen verifyCdc/Hosted outstanding. Earlier #327 closure is historical; neither rejected CI commit restored. |
| #328 `15e71ef2` | Native AMD64 import, fixed verification-local tag, IfNotPresent, existing daemon lease; removed OCI parsing/probe/identity repetition and exclusive fixtures; keep Matching image digest, ownership, actual business/fault/cleanup proofs. | 15085: 219 JUnit + 28 manifest, staticAnalysis PASS. Standards and Spec GO 0/0/0 exact tree a72dd2e2; #328 CLOSED source-level. Live/Hosted deferred to #333/#340. |
| #329 `2eab3b16` | Native kind delete only; retain observed node container IDs and owned volumes, daemon revalidation, absence of exact IDs and labels; preserve private files on uncertain partial creation. | 87270 focused PASS; 59346: 221 JUnit + 28 manifest, staticAnalysis PASS; 9 executed/171 cached. 83897 failed style, corrected. Live partial failure/teardown and independent review remain required. |
| #330 `8be03224` | Removed unconsumed pre-submit offset JSON receipt; preserve actual in-memory offsets, key/partition/raw command bytes and delivery count, failed submission diagnostics and typed verification. | 92566: 67 verifier + 221 Kubernetes + 28 manifest, staticAnalysis PASS; 20 executed/162 cached. Independent review and deployed positive/negative Kafka witness outstanding. |
| #331 current Risk/Account owners | Native Gradle task exists, but current runner dispatches to Java migration runner. Direct substitution would lose authenticated connection, ownership, grant/catalog, default ACL, history and fresh-schema protections. Retain until equivalent native Flyway + SQL authorization path is demonstrated. | 68363 fresh Risk 2/2 + Account 1/1 restricted-role tests PASS on existing owner path, not native migration parity. Native migration, remaining negative cases and consumer cutover BLOCKED. |
| #332 approved artifact and current delivery | Preserve official-source freshness, immutable approved bytes, checksums and deterministic routing. Do not retire YAML planner or legacy readers until native distribution proves mounted byte parity including >900 KiB OCI case. | 68363 builder 13 and shared contract 7 UP-TO-DATE, zero failure/error/skip in existing XML. Prior approved Local raw JSON SHA/size and Kustomize comparison recorded in this ledger; live mounted-byte proof outstanding. |

### Supplemental source checkpoint at `a88db07d` (2026-12-09)

The table below retains the original 375-row historical inventory and its
`8be03224` source-state column. The current Git tree contains 365 tracked
`tools/` paths, including the additional current CDC ownership fixture.
This is not a completion claim for the per-consumer retirement audit.

| Current path or slice | Disposition and current oracle | Evidence / remaining gap |
|---|---|---|
| CdcEnvironment.java; CdcOwnedResources.java (new, 78 lines); CdcRunEvidence.java; CdcElectedLeaderProbePhaseTest.java; CdcRunEvidenceTest.java | KEEP exact per-attempt container, anonymous mount and network identities; wait all sibling startups before native teardown; consolidate successful-only cleanup check. No new Gate task. | Integration `988f02bc` source/tree exact; worker6 Standards and worker9 Spec GO 0/0/0. 72655 ordinary 47/47/static PASS; 24323 default verifyCdc exit0, fresh CDC8/recovery80, ordinary47 cached. Integrated five paths at `25ab9e53` byte-identically; +135/-49. Actual Hosted UNVERIFIED. #327 CLOSED. |
| #328 final source `15e71ef2` | KEEP native image import/build, daemon lease, Matching session identity and business checks; retired obsolete private image probes. | Exact final independent Spec GO reconfirmed; Standards GO same tree. 15085 219 ordinary +28 manifest/static PASS. #328 CLOSED; live deferred. |
| #329 `2eab3b16` | KEEP native Kind deletion with exact original container/volume ownership and failed-attempt evidence. | Standards and Spec GO 0/0/0; 59346 221+28/static PASS. Live ownership/partial/interrupted lifecycle remains OPEN; no early Kind cluster. |
| KafkaRecordObserver.java; KafkaMatchingCommandProbe.java; KafkaRawEventPageTest.java | KEEP physical/raw bytes, logical ID and key equality, duplicate/routing integrity, read_committed, retained beginning offsets, bounded complete frozen drain; remove obsolete receipts, not the business oracle. | RED56436/GREEN6353 for missing retained history; RED30927/GREEN61780 for miskeyed coexistence. 88189 real embedded transaction visibility and post-first-match incomplete drain PASS; 50674 69 verifier +221 cached Kubernetes +28 manifest/static PASS. Final `a88db07d` review requested, no live Risk/Kafka closure. |
| #331 native Flyway path; FlywayTaskProbe; VerifiedMigratorDataSource; MigrationExecutor; six deployment owners | HOLD current restricted migration/grant/attestation oracles. Native aggregate test currently supplies disposable administrator credentials, not owner-role parity. | 11561 verifyPostgres exit0; 32 bootstrap,14 publications,40 migration,1 native task integration,385 Query tests. No separate postgresJdbcTest XML count asserted. BLOCKED restricted native parity and secure approved runner cutover; preserve existing runner and all negative rights/history checks. |
| ManifestSchemas.java; ManifestSchemaTest.java; deploy/k8s/overlays/local-oci-artifact | Retire old Matching-only JSON patch and temporary renderer; native named-volume overlay with shared /payload paths and readonly consumer mounts. KEEP existing planner/validators until valid mounted parity. | `f4186760` both axes GO 0/0/0. RED47058/58564 GREEN26489; 65185 builder13/shared7 cached, risk251/query385/kube221/manifest28 fresh, static PASS. Docker 94546/57317/69392: 921601 synthetic padded bytes, SHA256 137bf585aed57774c9ce42ad12e7c06cde923a6d443d3795e32fab741c4b7406, identical mounted copies, readonly denial, owned resources cleaned. Not canonical artifact/live Kind proof. Placeholder digest, oversized input rejection, verification Job ConfigMap and selected expected day/hash binding remain. #332 OPEN. |

Native dependency query 81453 confirmed #333 blocked by #329/#310/#325,
#334 by #330/#312, #335/#336 by #331, #337 by #335/#336, #338 by #337,
#339 by #338, and #340 by #333/#334/#337/#339/#332/#314/#286
(#328 CLOSED). Source/live acceptance separation for #329/#330/#332
requires explicit approval; do not rewrite dependencies or close issues to
manufacture readiness. No CI/Gate/runner changes since `d2ea7723`.
Pinned LLVM 21.1.6 source-input comparison against `cdfad72e` found no
changes in proto, matching-engine, CMake, vcpkg, triplets or .clang-tidy.
Reuse the historical 33-TU parity receipt rather than assert a fresh run
using installed LLVM 21.1.8. Final Native/Hosted/verifyAll and the single
Fresh Local campaign remain unverified.

Remaining HOLD/CANDIDATE/BLOCKED rows still require individual consumer,
original-invariant, replacement-oracle and consequential-negative evidence
before retirement. The source reconciliation alone does not complete that
audit. Do not open a second Fresh Kind cluster to satisfy an isolated issue.

Each row is a discovered file, **not** a removal approval. Length counts
newline-delimited physical lines for readable text only; binary is marked `—`.
`HOLD` is the default protective status. Every `CANDIDATE`, `RETIRE-AFTER`
and `BLOCKED` row requires an actual source-aligned public positive/negative
replacement and cross-module consumer migration before deletion.

| Path | Historical lines | Role | Disposition | Named current obligation or next gate | Source state at `8be03224` vs `1c6cdff3` |
|---|---:|---|---|---|---|
| `tools/dependency-tests/README.md` | 94 | documentation | HOLD | active module wiring; retire only with final consumer migration #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/build.gradle.kts` | 121 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/gradle.lockfile` | 137 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcConnect.java` | 183 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcConnectDiagnosticsTest.java` | 69 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcConnectorContractsTest.java` | 64 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcElectedLeaderProbePhase.java` | 203 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcElectedLeaderProbePhaseTest.java` | 537 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcEnvironment.java` | 365 | JUnit test/fixture | KEEP | #327 real Docker fixed loopback, bounded start and fail-closed | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcEnvironmentKafkaOptionsTest.java` | 97 | JUnit test/fixture | KEEP | NMT/Kafka options; old false-positive binding test removed | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcOutbox.java` | 160 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcOwner.java` | 29 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcPortBindingIntegrationTest.java` | 161 | Historical JUnit test/fixture | REVERTED | Candidate at `6740524c`, removed by `0d979832` with its exclusive gate wiring; historical collision/retry/exhaustion/cleanup evidence only. Not a current regression or a restoration request | ABSENT; reverted candidate, not baseline |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcRunEvidence.java` | 278 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CdcRunEvidenceTest.java` | 166 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CompiledOutboxPublisherGuardTest.java` | 103 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CriticalCdcProvisioner.java` | 130 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/CriticalCdcPublication.java` | 114 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/FlywayInventoryTest.java` | 106 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/FlywayOwners.java` | 30 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/FlywayRuntimeSeedTest.java` | 54 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/FlywayTaskProbe.java` | 67 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/KafkaPublication.java` | 174 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/KafkaTransactionalFencingL2Test.java` | 765 | JUnit test/fixture | KEEP | transaction fencing/replay; an 'obsolete' local variable is not a retired test | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/OutboxCdcIntegrationTest.java` | 176 | JUnit test/fixture | KEEP | CDC RF1/RF3 committed Observation-before-ACK and redelivery | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/PostgresConnections.java` | 99 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/PostgresContracts.java` | 81 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/PostgresIntegrationTest.java` | 45 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/PostgresLiveTest.java` | 33 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/PostgresQueryPlansTest.java` | 17 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/RiskCdcObserverTransport.java` | 556 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/java/com/simplematch/tools/dependencies/RiskCdcObserverTransportGateTest.java` | 51 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #327/#339 | PRESENT; baseline unchanged |
| `tools/dependency-tests/src/test/resources/postgres-contracts.json` | 116 | test input | HOLD | test fixture; inspect material positive/negative before deletion #327/#339 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/build.gradle.kts` | 320 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #328/#329/#333 | PRESENT; +56/-22 |
| `tools/kubernetes-tests/gradle.lockfile` | 127 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/BoundedCommand.java` | 174 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/DiagnosticText.java` | 60 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/DockerContext.java` | 30 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/DockerIdentity.java` | 27 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KindApiEgress.java` | 81 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KindEnvironment.java` | 235 | Java main/helper | REDUCE | run-owned creation/teardown, exact source and node identity #329 | PRESENT; +13/-28 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KindHealth.java` | 24 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +0/-12 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KindMode.java` | 26 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KindTopology.java` | 88 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +0/-6 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesBuildInputs.java` | 98 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +17/-57 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesBusinessEnvironment.java` | 212 | Java main/helper | REDUCE | existing one-run lifecycle/client; preserve scenario business seam #329 | PRESENT; +11/-50 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesClient.java` | 136 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesConnectors.java` | 222 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesDiagnostics.java` | 207 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +1/-3 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesDocuments.java` | 79 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +1/-31 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesFixCredentials.java` | 137 | Java main/helper | KEEP | public FIX two/three-account identity, no retired overload #327 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesGatewayAdmission.java` | 146 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesImageArchive.java` | 80 | Java main/helper | RETIRED | native Docker export #328 | ABSENT; +0/-80 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesImageAttachment.java` | 66 | Java main/helper | RETIRED | native OCI responsibility #328 | ABSENT; +0/-66 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesImageIndex.java` | 201 | Java main/helper | RETIRED | native Docker export and kind import; no CRI identity replacement #328 | ABSENT; +0/-201 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesImages.java` | 199 | Java main/helper | REDUCE | native AMD64 export and sequential import retained; private probes and identity map retired; Matching digest remains a domain input #328 | PRESENT; +45/-108 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesInput.java` | 58 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +38/-0 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesJobs.java` | 74 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesNamespace.java` | 127 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +2/-57 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesOwnership.java` | 36 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +3/-0 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesPortForward.java` | 109 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesPostgres.java` | 65 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesPostgresCredentials.java` | 74 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesPrerequisites.java` | 172 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +1/-4 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesProfile.java` | 108 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +0/-5 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesQueryCredentials.java` | 142 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesRiskCredentialDenial.java` | 168 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesScenarioTarget.java` | 39 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesSettings.java` | 51 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +5/-4 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesSource.java` | 74 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesTeardown.java` | 40 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesUnifiedTlsCredentials.java` | 112 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/KubernetesWorkloadImages.java` | 172 | Historical Java main/helper | RETIRED | deleted in e7a5e50c; actual readiness, Job completion and business assertions replace separate image proof; fault Pod UID ownership retained #328 | ABSENT; +0/-172 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryBudget.java` | 57 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryContainerInventory.java` | 29 | Java main/helper | KEEP | post-measurement owner/node/container inventory #310 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryContainers.java` | 151 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +32/-7 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryCriCommand.java` | 11 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryEvidence.java` | 149 | Java main/helper | KEEP | post-peak RSS/cgroup/OOM attribution #310 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryFootprint.java` | 62 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +24/-0 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryIncarnations.java` | 46 | Java main/helper | KEEP | Pod/container incarnation and UID attribution #310 | PRESENT; +48/-21 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryLinuxMetrics.java` | 98 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +9/-2 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryLive.java` | 140 | Java main/helper | KEEP | actual run cgroup/container metrics, not synthetic memory budget #310 | PRESENT; +14/-24 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryPlan.java` | 95 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryPodLifecycle.java` | 122 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +2/-24 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalMemoryQuantities.java` | 35 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/LocalPostgresIdentity.java` | 12 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/ManifestSchemas.java` | 101 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/ManifestWorkloadPolicy.java` | 34 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/OperationBudget.java` | 33 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/OwnedKindCluster.java` | 266 | Java main/helper | KEEP | foreign cluster adoption/cleanup refusal until native proof #329 | PRESENT; +50/-78 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/OwnedNamespace.java` | 45 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +3/-40 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/PinnedManifestTools.java` | 109 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/RiskCommandDeployment.java` | 342 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; +2/-3 |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/RiskCommandProbe.java` | 116 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/VerificationContext.java` | 11 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/VerificationRequest.java` | 11 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/VerificationResources.java` | 16 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/VerificationRun.java` | 104 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/java/com/simplematch/tools/kubernetes/VerificationWorkspace.java` | 134 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/resources/risk-command/account-buy.sql` | 7 | runtime/immutable input | HOLD | runtime/input artifact; verify consumers and bytes #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/resources/risk-command/admission.sql` | 7 | runtime/immutable input | HOLD | runtime/input artifact; verify consumers and bytes #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/main/resources/risk-command/outbox.sql` | 8 | runtime/immutable input | HOLD | runtime/input artifact; verify consumers and bytes #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/BoundedCommandTest.java` | 156 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/CompleteLocalVerificationContractTest.java` | 85 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/DockerContextTest.java` | 24 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/HardResetSafetyTest.java` | 127 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KindApiEgressTest.java` | 29 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KindTopologyTest.java` | 62 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +3/-0 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesApiFixture.java` | 230 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesBusinessCleanupTest.java` | 80 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | ABSENT; +0/-80 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesConnectorsTest.java` | 135 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesConsumerRestart.java` | 305 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +6/-21 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesConsumerRestartTest.java` | 181 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +11/-13 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesCriticalDelivery.java` | 285 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesCriticalDeliveryPauses.java` | 36 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesCriticalDeliveryPausesTest.java` | 119 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesCriticalIoc.java` | 530 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesCriticalIocTest.java` | 319 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesDiagnosticsTest.java` | 130 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesExpectedTopology.java` | 14 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesFiveOwnerStress.java` | 450 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +35/-6 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesFiveOwnerStressTest.java` | 111 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +40/-0 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesFixCredentialsTest.java` | 163 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesGatewayAdmissionAudit.java` | 94 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesGatewayAdmissionAuditTest.java` | 67 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesGatewayAdmissionTest.java` | 210 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesGatewayRecovery.java` | 109 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesImageArchiveTest.java` | 54 | JUnit test/fixture | RETIRED | exclusive private archive tests #328 | ABSENT; +0/-54 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesImageAttachmentDiagnosticTest.java` | 31 | JUnit test/fixture | RETIRED | exclusive private attachment tests #328 | ABSENT; +0/-31 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesImageIndexTest.java` | 317 | JUnit test/fixture | RETIRED | exclusive private index tests #328 | ABSENT; +0/-317 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesImageLoadingTest.java` | 95 | Historical JUnit test/fixture | RETIRED | Configuration-only relocation/archive assertions exercised before deletion; existing worker selection assertion moved into KindTopologyTest for Query stop-fence coverage | ABSENT; +0/-95 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesInitialOpenBarrierProof.java` | 121 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesInitialOpenBarrierProofTest.java` | 133 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesInputTest.java` | 90 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +39/-0 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesJobsTest.java` | 154 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesMatchingCrash.java` | 218 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesMatchingCrashTest.java` | 144 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesMatchingEventQueries.java` | 46 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesMatchingEvents.java` | 98 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesMatchingEventsTest.java` | 161 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesMatchingObserverTransport.java` | 157 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +34/-12 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesMatchingObserverTransportTest.java` | 59 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +42/-0 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesMatchingPause.java` | 197 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesMatchingRecovery.java` | 204 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesNamespaceTest.java` | 118 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +12/-33 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesObserverPodLifecycle.java` | 253 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesOrderFacts.java` | 7 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesOwnershipTest.java` | 60 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesPausedAccountCatchup.java` | 419 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +1/-7 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesPausedAccountCatchupTest.java` | 142 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesPausedAccountPublisher.java` | 140 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesPortForwardTest.java` | 108 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryActiveProcessing.java` | 142 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +0/-4 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryBusinessRead.java` | 227 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryCredentialsTest.java` | 104 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryExecution.java` | 364 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryHealth.java` | 244 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +6/-16 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryHealthTest.java` | 92 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +9/-17 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryPermissionMatrix.java` | 272 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryPermissionMatrixTest.java` | 74 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryPolicyReplacement.java` | 601 | JUnit test/fixture | KEEP | security: stale credentials and retired Pod UID rejected | PRESENT; +1/-7 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryPolicyReplacementTest.java` | 134 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryReplay.java` | 587 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +0/-4 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryReplayTest.java` | 196 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryStopFence.java` | 164 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryTransport.java` | 387 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryTransportTest.java` | 89 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesRiskCredentialDenialTest.java` | 58 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesSettingsProfileTest.java` | 60 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +1/-1 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesSourceTest.java` | 156 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesTeardownTest.java` | 51 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesTradingClose.java` | 177 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesUnifiedMarketData.java` | 143 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +0/-8 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesUnifiedSourceCompletenessOracle.java` | 581 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesUnifiedSourceCompletenessOracleTest.java` | 581 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/LocalMemoryBudgetTest.java` | 349 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +19/-12 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/LocalMemoryEvidenceTest.java` | 111 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +92/-0 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/LocalMemoryLinuxMetricsDiagnosticTest.java` | 24 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/ManifestSchemaTest.java` | 386 | JUnit test/fixture | KEEP | rendered Local current resource/Lease and negative rejection | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/MatchingFleetLiveSafetyTest.java` | 170 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/OwnedKindClusterTest.java` | 92 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; +24/-0 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/OwnedNamespaceTest.java` | 91 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | ABSENT; +0/-91 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/PinnedManifestToolsTest.java` | 161 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/RestingBuyKubernetesTest.java` | 484 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/RestingBuyProfileTest.java` | 302 | JUnit test/fixture | KEEP | current scenario resources and deprecated-resource absence | PRESENT; +0/-2 |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/RiskCommandKubernetesTest.java` | 60 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/RiskCommandProfileTest.java` | 114 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/UnifiedMarketDataIsolationAssertions.java` | 70 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/UnifiedMarketDataIsolationAuditTest.java` | 180 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/UnifiedMarketDataIsolationKubernetesTest.java` | 514 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/VerificationRunTest.java` | 304 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/VerificationWorkspaceTest.java` | 113 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/resources/resting-buy/five-owner-stress.sql` | 84 | test input | HOLD | test fixture; inspect material positive/negative before deletion #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/kubernetes-tests/src/test/resources/resting-buy/gateway-delivery.sql` | 13 | test input | HOLD | test fixture; inspect material positive/negative before deletion #328/#329/#333 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/build.gradle.kts` | 21 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/config/market-reference/approved/2026-08-17/approval-report.json` | 1 | runtime/immutable input | HOLD | runtime/input artifact; verify consumers and bytes #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/config/market-reference/approved/2026-08-17/delivery/manifest.yaml` | 28 | runtime/immutable input | HOLD | runtime/input artifact; verify consumers and bytes #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/config/market-reference/approved/2026-08-17/market_reference.json` | 1 | runtime/immutable input | HOLD | runtime/input artifact; verify consumers and bytes #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/config/market-reference/approved/2026-08-17/market_reference.sha256` | 1 | runtime/immutable input | HOLD | runtime/input artifact; verify consumers and bytes #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-11/approval-report.json` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-11/delivery/manifest.yaml` | 28 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-11/market_reference.json` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-11/market_reference.sha256` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-25/approval-report.json` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-25/delivery/manifest.yaml` | 28 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-25/market_reference.json` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-25/market_reference.sha256` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-26/approval-report.json` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-26/delivery/manifest.yaml` | 28 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-26/market_reference.json` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-26/market_reference.sha256` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-27/approval-report.json` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-27/delivery/manifest.yaml` | 28 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-27/market_reference.json` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/data/2026-08-27/market_reference.sha256` | 1 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/gradle.lockfile` | 135 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/ArtifactDeliveryPlan.java` | 28 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/ArtifactDeliveryPlanner.java` | 175 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/ArtifactDeliveryType.java` | 9 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/DailyArtifactStore.java` | 85 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/DailyMarketReferenceWorkflow.java` | 55 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/DirectoryOfficialSourceTransport.java` | 35 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/FinalArtifact.java` | 39 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/HttpOfficialSourceTransport.java` | 51 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/MarketReferenceBuildException.java` | 14 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/MarketReferenceBuilderMain.java` | 118 | Java main/helper | KEEP | official feed -> deterministic immutable artifact #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/NormalizedOfficialMarketData.java` | 29 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialCompanySourceParser.java` | 72 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialDateParser.java` | 35 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialJsonRows.java` | 45 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialMarketDataNormalizer.java` | 165 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialMarketDataSources.java` | 34 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialPriceSourceParser.java` | 149 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialSourceFreshnessValidator.java` | 77 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialSourceTransport.java` | 8 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialSourceType.java` | 57 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialTradingCalendar.java` | 36 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/OfficialTradingCalendarParser.java` | 44 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/PhaseOneMarketRules.java` | 35 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/PriceFacts.java` | 10 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/RetrievedOfficialSource.java` | 51 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/main/java/com/simplematch/marketreference/builder/TwdUnits.java` | 31 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/test/java/com/simplematch/marketreference/builder/ArtifactDeliveryPlannerTest.java` | 69 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/test/java/com/simplematch/marketreference/builder/OfficialMarketDataNormalizerTest.java` | 232 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/test/java/com/simplematch/marketreference/builder/OfficialSourceFixtures.java` | 33 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/test/java/com/simplematch/marketreference/builder/SingleDailyArtifactTest.java` | 113 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/test/resources/official-sources/tpex-companies.json` | 8 | test input | HOLD | test fixture; inspect material positive/negative before deletion #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/test/resources/official-sources/tpex-daily-limits.json` | 18 | test input | HOLD | test fixture; inspect material positive/negative before deletion #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/test/resources/official-sources/twse-companies.json` | 8 | test input | HOLD | test fixture; inspect material positive/negative before deletion #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/test/resources/official-sources/twse-daily-limits.json` | 18 | test input | HOLD | test fixture; inspect material positive/negative before deletion #332 | PRESENT; baseline unchanged |
| `tools/market-reference-builder/src/test/resources/official-sources/twse-trading-calendar.json` | 14 | test input | HOLD | test fixture; inspect material positive/negative before deletion #332 | PRESENT; baseline unchanged |
| `tools/native/clang_tidy_ci.py` | 190 | native/script/other | KEEP | minimal source-scope, checkout, analyzer exit and native export validation; exact pinned parity and fault rejection observed #308; Hosted pending | PRESENT; baseline unchanged |
| `tools/native/verify_capacity_benchmark_args.cmake` | 35 | native/script/other | HOLD | current helper/CLI; inspect actual public dependency and negatives #308 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/README.md` | 208 | documentation | HOLD | active module wiring; retire only with final consumer migration #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/build.gradle.kts` | 71 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/gradle.lockfile` | 101 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/BootstrapCatalog.java` | 161 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/BootstrapExecutor.java` | 188 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/BootstrapReservedSchemas.java` | 65 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/BootstrapRoleInventory.java` | 134 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/BootstrapSchemaInventory.java` | 131 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/BootstrapSql.java` | 41 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PostgresBootstrap.java` | 95 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PostgresBootstrapMain.java` | 52 | Java main/helper | RETIRE-AFTER | SQL/psql bootstrap identity and rollback replacement #338 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PostgresPublicationReadinessMain.java` | 57 | Java main/helper | RETIRE-AFTER | native SQL + connector identity proof #339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PostgresPublications.java` | 86 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PostgresPublicationsMain.java` | 47 | Java main/helper | RETIRE-AFTER | native SQL restricted publication readiness/provision #339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PublicationAuthenticatedSessions.java` | 45 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PublicationCatalog.java` | 116 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PublicationNonTableRights.java` | 47 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PublicationPhase.java` | 92 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/PublicationRights.java` | 158 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/main/java/com/simplematch/tools/postgresql/ScramVerifier.java` | 68 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/test/java/com/simplematch/tools/postgresql/CdcCredentialConfigurationTest.java` | 83 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/test/java/com/simplematch/tools/postgresql/PostgresBootstrapFailureTest.java` | 77 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/test/java/com/simplematch/tools/postgresql/PostgresBootstrapIntegrationTest.java` | 926 | JUnit test/fixture | KEEP | fresh cluster roles/schema/identity/rollback #338 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/test/java/com/simplematch/tools/postgresql/PostgresPublicationReadinessMainTest.java` | 78 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/test/java/com/simplematch/tools/postgresql/PostgresPublicationsFailureTest.java` | 76 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/test/java/com/simplematch/tools/postgresql/PostgresPublicationsIntegrationTest.java` | 420 | JUnit test/fixture | KEEP | insert-only publication, login, privilege/rollback #339 | PRESENT; baseline unchanged |
| `tools/postgresql-bootstrap/src/test/java/com/simplematch/tools/postgresql/ScramVerifierTest.java` | 29 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #338/#339 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/README.md` | 61 | documentation | HOLD | active module wiring; retire only with final consumer migration #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/build.gradle.kts` | 45 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #331/#335/#336/#337 | PRESENT; +2/-1 |
| `tools/postgresql-migration/gradle.lockfile` | 106 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #331/#335/#336/#337 | PRESENT; +1/-1 |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/AccountRuntimeGrants.java` | 34 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/MigrationCatalogVerifier.java` | 193 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/MigrationEffectivePrivileges.java` | 73 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/MigrationExecutor.java` | 100 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/MigrationGrants.java` | 105 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/MigrationReservedBoundaryVerifier.java` | 69 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/MigrationRunAttestation.java` | 50 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/MigrationSchemaGuard.java` | 195 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/PersistenceRuntimeGrants.java` | 30 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/PostgresMigration.java` | 186 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/PostgresOwnerMigrationMain.java` | 82 | Java main/helper | RETIRE-AFTER | six native owner Flyway migrations and grants #337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/QueryRuntimeGrants.java` | 30 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/QuickFixRuntimeGrants.java` | 39 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/RiskRuntimeGrants.java` | 29 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/SqlIdentifiers.java` | 26 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/UnifiedRuntimeGrants.java` | 31 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/main/java/com/simplematch/tools/postgresql/VerifiedMigratorDataSource.java` | 84 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/java/com/simplematch/tools/postgresql/PostgresMigrationIntegrationTest.java` | 1371 | JUnit test/fixture | KEEP | current fresh V1 checksum/history/role negative #337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/java/com/simplematch/tools/postgresql/PostgresMigrationPolicyTest.java` | 28 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/account/V1__create_sample_objects.sql` | 1 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/pending-version/V1__create_sample_objects.sql` | 18 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/pending-version/V2__must_not_run.sql` | 1 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/persistence/V1__create_sample_objects.sql` | 1 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/query/V1__create_sample_objects.sql` | 1 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/quickfix/V1__create_sample_objects.sql` | 1 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/risk/V1__create_sample_objects.sql` | 18 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/unified/V1__create_sample_objects.sql` | 1 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/unsafe-defaults/V1__grant_public_function_execute.sql` | 2 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/unsafe-definer/V1__create_definer_writer.sql` | 6 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/unsafe-missing-usage/V1__revoke_runtime_schema_usage.sql` | 2 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/postgresql-migration/src/test/resources/pg275/unsafe-schema/V1__grant_public_schema_usage.sql` | 1 | test input | HOLD | test fixture; inspect material positive/negative before deletion #331/#335/#336/#337 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/README.md` | 71 | documentation | HOLD | active module wiring; retire only with final consumer migration #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/build.gradle.kts` | 22 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/gradle.lockfile` | 90 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/main/java/com/simplematch/tools/recovery/CdcCommands.java` | 120 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/main/java/com/simplematch/tools/recovery/CdcOutboxProbe.java` | 82 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/main/java/com/simplematch/tools/recovery/CdcPublicationVerifier.java` | 233 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/main/java/com/simplematch/tools/recovery/DependencyRecoveryVerifier.java` | 184 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/main/java/com/simplematch/tools/recovery/EvidenceFiles.java` | 54 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/main/java/com/simplematch/tools/recovery/JsonReports.java` | 35 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/main/java/com/simplematch/tools/recovery/RecoveryEvidenceVerifierMain.java` | 42 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/main/java/com/simplematch/tools/recovery/ReportFields.java` | 44 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/test/java/com/simplematch/tools/recovery/CdcPublicationCommandsTest.java` | 342 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/test/java/com/simplematch/tools/recovery/CommandResult.java` | 41 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/test/java/com/simplematch/tools/recovery/DependencyRecoveryVerifierTest.java` | 163 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/test/resources/cdc/baseline.tsv` | 2 | test input | HOLD | test fixture; inspect material positive/negative before deletion #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/test/resources/cdc/probe.json` | 15 | test input | HOLD | test fixture; inspect material positive/negative before deletion #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/test/resources/cdc/record.json` | 42 | test input | HOLD | test fixture; inspect material positive/negative before deletion #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/test/resources/kafka.json` | 109 | test input | HOLD | test fixture; inspect material positive/negative before deletion #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/test/resources/postgresql.json` | 46 | test input | HOLD | test fixture; inspect material positive/negative before deletion #312/#334 | PRESENT; baseline unchanged |
| `tools/recovery-evidence-verifier/src/test/resources/redis.json` | 45 | test input | HOLD | test fixture; inspect material positive/negative before deletion #312/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/build.gradle.kts` | 128 | Gradle/module wiring | REDUCE | retain Risk Job and live Kafka observer; retire two orphan snapshot tasks #334 | PRESENT; -52 |
| `tools/risk-matching-e2e-verifier/gradle.lockfile` | 191 | Gradle/module wiring | HOLD | active module wiring; retire only with final consumer migration #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/AdminKafkaObservationSession.java` | 274 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; +80/-14 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/Bytes.java` | 89 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/InitialOpenBarrierVerifier.java` | 173 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/KafkaMatchingCommandProbe.java` | 248 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/KafkaObservationHttpServer.java` | 130 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; +3/-0 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/KafkaObservationServerMain.java` | 85 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/KafkaObservationSession.java` | 296 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; +7/-0 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/KafkaRecordObserver.java` | 347 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; +11/-12 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/MarketDataSnapshotObservationMain.java` | 94 | Java main/helper | RETIRE | orphan plaintext CLI; retained mTLS public snapshot #334 | REMOVED; -94 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/MarketDataSnapshotObserver.java` | 197 | Java main/helper | REDUCE | retain actual mTLS caller and complete snapshot checks #334 | PRESENT; +4/-39 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/MarketDataSnapshotRecoveryObservationMain.java` | 83 | Java main/helper | RETIRE | orphan plaintext CLI; retained real UMD recovery owner #334 | REMOVED; -83 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/MarketDataSnapshotRecoveryObserver.java` | 344 | Java main/helper | RETIRE | orphan legacy marker protocol; current runtime/replay tests #334 | REMOVED; -344 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/MatchingEventObservationMain.java` | 436 | Java main/helper | RETAIN | live command/event evidence callers; physical page alone is insufficient #334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/MatchingEventRedeliveryMain.java` | 152 | Java main/helper | RETAIN | actual cancellation redelivery caller and exact-byte proof #334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/MatchingEventsSourcePageReader.java` | 162 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/ObservedRecord.java` | 18 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/RiskAdmissionProbe.java` | 294 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/RiskAdmissionSemantics.java` | 114 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/RiskMatchingE2eVerifierMain.java` | 157 | Java main/helper | REDUCE | consolidate CLI adapters after gRPC -> raw Kafka public proof #330 | PRESENT; +0/-2 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/RiskMatchingScenario.java` | 519 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/VerificationDeadline.java` | 40 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/VerificationEvidenceDirectory.java` | 22 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/VerificationEvidenceWriter.java` | 162 | Java main/helper | CANDIDATE | duplicate receipt vs JUnit/Kafka current test; confirm all consumers #330 | PRESENT; +0/-29 |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/VerificationFailure.java` | 48 | Java main/helper | HOLD | current helper/CLI; inspect actual public dependency and negatives #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/java/com/simplematch/tools/riskmatchinge2e/VerifierArguments.java` | 152 | Java main/helper | CANDIDATE | private CLI parsing and Docker entrypoint; migrate all callers #330 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/main/resources/log4j2.xml` | 16 | runtime/immutable input | HOLD | runtime/input artifact; verify consumers and bytes #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/InitialOpenBarrierVerifierTest.java` | 239 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/KafkaObservationHttpServerTest.java` | 301 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/KafkaRawEventPageTest.java` | 351 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; +287/-2 |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/MarketDataSnapshotObserverTest.java` | 135 | JUnit test/fixture | REDUCE | consolidate request/identity and wrong trust at retained mTLS seam #334 | PRESENT; +12/-58 |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/MarketDataSnapshotRecoveryObserverTest.java` | 114 | JUnit test/fixture | RETIRE | exclusive legacy plaintext recovery/marker fixture; real UMD owner retained #334 | REMOVED; -114 |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/MatchingCommandObservationTest.java` | 62 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/MatchingEventObservationMainTest.java` | 449 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/MatchingEventRedeliveryMainTest.java` | 114 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/RiskAdmissionProbeTest.java` | 375 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/RiskMatchingScenarioTest.java` | 211 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/VerificationDeadlineTest.java` | 60 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; baseline unchanged |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/VerificationEvidenceWriterTest.java` | 65 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; +1/-1 |
| `tools/risk-matching-e2e-verifier/src/test/java/com/simplematch/tools/riskmatchinge2e/VerifierArgumentsTest.java` | 74 | JUnit test/fixture | HOLD | current test or fixture; classify transition-only case-by-case #330/#334 | PRESENT; baseline unchanged |
