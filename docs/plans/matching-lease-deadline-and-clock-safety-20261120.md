# Matching Lease deadline and clock-safety design

Status: **implementation in progress; isolated verification incomplete**.
Local-only applicability (2026-12-01): this dated design's references to a
full production-scale deployment and an old 15-owner configuration are historical
evidence boundaries, not an obligation to certify Staging/Production. ADR-0018
selects five Matching owners with up to 400 books per owner. Lease self-fencing,
monotonic deadlines, strict owner authority and the corresponding isolated Local
negative tests remain necessary; a conditional L2 architecture is not a substitute
for those safety contracts.
Original proposal: 2026-11-20. Decisions/initial code: 2026-11-24.
Scope: the Kubernetes mode of the native Matching ownership adapter and
permit. ADR 0010 remains the accepted policy; this document makes the
remaining guarantees and required decisions explicit.

**Validation scope update (2026-11-24):** Local hardware cannot support the
full production-scale topology. Full-scale acceptance is excluded here;
functionally equivalent small isolated correctness tests remain required.
Future evidence must come from unit/fake-clock tests and disposable isolated
Kubernetes/Kafka environments, never from live deployments, the canonical
cluster or registry. This removes a validation *environment*, not the
ownership, replay, zero-loss, or no-duplicate-business-effect requirements.

## Confirmed decisions and current implementation (2026-11-24)

- **A — selected:** Strict `last_confirmed_renewal + 5s`. Each validated
  confirmation resets that local deadline. `allows_processing()` and external
  admission now sample the clock under the Permit revocation mutex; timeout,
  unusable clock or backwards time permanently self-fences. Observer callbacks
  are not the enforcement authority. New fake-clock tests pass.
- **B — selected for Linux, subject to isolated validation:** Monotonic
  `CLOCK_BOOTTIME` includes suspend; no silent `steady_clock` fallback. Clock
  API is test-injectable. Linux suspend/rate bounds and hot-path costs are not
  yet validated in isolated conditions.
- **C — selected protocol; partially implemented:** A held foreign Lease never
  expires by comparing local wall clock to its `renewTime`. A contender tracks
  a fresh observed record for at least a pinned 15s plus a **certified** margin,
  resetting on any change/error. The adapter now checks exact UID/RV with
  atomic JSON Patch `test` operations, validates the returned holder, UID,
  changed RV, duration and renewTime, and rejects overly late responses.
  A second monotonic freshness check runs **inside Permit confirmation under
  the revocation mutex**, covering a pause after HTTP validation but before
  admission. The freshness budget begins before formatting `renewTime`, not
  merely at PATCH dispatch.
  **No cross-node rate/margin certification or real API-server competing-
  writer tests yet.** Absent an explicit certified margin, a replacement
  encountering a held Lease remains NOT_READY; automatic takeover is *not*
  verified safe. That availability limitation is deliberate until D.
- **D — existing lightweight mechanism rejected; L2 design selected:** Preserve
  at-least-once deterministic replay and existing business identities. The Permit
  rejects *new* admission after its deadline, but already queued librdkafka
  records and already admitted offset commits may arrive later. This leaves
  an inter-owner Kafka ordering/offset-regression race reproduced on a real
  Kafka 4.3.1 broker. See [the verification report](../verification/archive/matching-lease-clock-and-fencing-20261124.md).
  Added Coordinator late-ACK guard and fixed Market Data's duplicate-ID-at-new-
  offset checkpoint handling with RED→GREEN tests, but that is **not** a
  complete broker/sink fencing proof. Do not certify overlapping owners.
  The owner selected Kafka Transactions **for detailed design and isolated
  evaluation before production implementation**. A second real broker lab
  demonstrated that a stale A can initialize the same `transactional.id`
  *after* B and reverse-fence B, and ID-only transactional group commits can
  still regress offsets 4 -> 2. Actual group generation rejects stale commits,
  but the current manual assignment has no joined generation. See
  [L2 design](matching-kafka-transactions-l2-20261124.md) and
  [L2 broker verification](../verification/archive/matching-kafka-transactions-l2-20261124.md).
  No production L2 implementation is authorized until the safety gap is closed.
- **E — selected:** Keep conditional PATCH (now JSON Patch, rather than the
  old merge PATCH) pending real API-server tests; derive and validate
  `trading_session_id = YYYY-MM-DD-regular` from `trading_day`, preserving V1
  event and trade ID preimages. Static mode uses its own non-expiring permit,
  but matching_main rejects it in Kubernetes or with an explicit production
  environment marker; a boolean flag is not independent ownership evidence.

The following sections preserve the **original design analysis** for audit;
statements about the "current" old implementation describe the original
2026-11-20 baseline unless a 2026-11-24 update above supersedes them.

## Existing contract and demonstrated gaps

ADR 0010 requires a fixed owner per partition and self-fencing after five
seconds of Lease uncertainty. Kubernetes admission is necessary before
replay, matching and Kafka external effects. The current implementation has
already hardened the terminal `kSelfFenced` state, prevents late successful
renewals from reviving a timed-out uncertainty period, and immediately fences
upon an observed unexpired foreign holder.

Two **conditional safety gaps remain**:

1. `LeaseFencedPartitionOwnershipPermit::allows_processing()` and
   `try_begin_external_admission()` only examine cached states. The current
   ownership observer invokes a synchronous `refresh()` every two seconds.
   If GET/PATCH blocks indefinitely, its `report_renewal_uncertainty()` and
   `evaluate_at()` callbacks may not execute at five seconds. An already
   permitted Matching runtime can still admit new effects. A libcurl request
   timeout helps normal execution but is not the deadline's safety authority.
2. `KubernetesLeaseOwnershipAdapter::refresh()` samples a pod-local
   `system_clock::now()` before GET and uses it to judge whether a foreign
   holder's self-written `spec.renewTime` is expired. Unknown absolute clock
   offset can make a live 15-second Lease appear expired. The existing
   `resourceVersion`-conditional PATCH only prevents conflicting writes;
   it does not validate the old holder's local admission or pending Kafka
   effects. The request's `renewTime` is also sampled before network I/O,
   so a slow GET/PATCH can publish a stale timestamp.

Strict RFC 3339 parsing and rounding of sub-microsecond fractions in
`kubernetes_lease_ownership_adapter.cpp` are already covered by tests; this
proposal does **not** reopen those earlier parsing fixes.

## Safety guarantees and explicit limitations

The primary enforceable deadline concerns the **authorization decision**:
no new processing or external-effect admission *whose permit validation
linearizes at or after the local deadline* may succeed. Evaluation must
happen under the Permit revocation mutex at that linearization point, not
only in a periodically scheduled observer. With a deterministic clock,
admission validation at `now < deadline` may proceed; validation at
`now >= deadline` must fail and irreversibly self-fence.

The selected conservative policy is `deadline = last_confirmed_renewal +
5 seconds`, where confirmation is the completed, validated successful Lease
update. This is **stronger** than starting five seconds only after a failed
request: it also bounds an observer that never starts or never finishes.
An alternate interpretation that retains the existing uncertainty grace is
`deadline = scheduled_next_refresh_due + 5 seconds`; the scheduled time must
be fixed at the last successful confirmation, never inferred from when a
possibly blocked observer finally returns. That alternative was **not** selected.
It may cause extra fail-closed restarts if the existing two-second poll plus
two one-second HTTP budgets, scheduling, or GC/CPU contention approach five
seconds. Before activation, measure and tune the polling/HTTP budgets to
preserve a meaningful margin; do not quietly lengthen the five-second limit.
The original proposal identified a hardcoded two-second observer interval.
Current `matching_main.cpp` instead reads
`MATCHING_LEASE_RENEW_INTERVAL_SECONDS` (default: two seconds) into
`lease_renew_interval` and uses that value for
`RuntimeSupervisorOptions.ownership_poll_interval`. The deployment also
declares this variable. Validate the effective Local configuration and
poll/HTTP budgets against the five-second fence deadline; the historical
hardcode concern is no longer an outstanding source defect.
The repository's explicit **static** ownership mode does not renew a
Kubernetes Lease; it requires a distinct, deliberately non-expiring permit
policy, rather than accidentally inheriting the Kubernetes deadline.
**Historical design concern (2026-11-20):** the original static path relied
only on `MATCHING_STATIC_OWNERSHIP_CONFIRMED=true` and was not restricted
to tests. **Current source** in `matching_main.cpp` additionally rejects
static ownership when `KUBERNETES_SERVICE_HOST` is set or
`MATCHING_ENVIRONMENT=production`, and requires explicit confirmation.
That guard still does not itself certify exclusivity for every non-Kubernetes
lab or justify overriding the five-second Lease fence.

The five-second guarantee is **not** a promise that an unscheduled process,
blocked kernel, or suspended machine executes an observer callback at an
exact external wall-clock instant. On its first subsequent admission check,
such a process must deny work based on elapsed time. If elapsed time must
include host suspend, use a suspend-aware monotonic source such as Linux
`CLOCK_BOOTTIME`, isolated behind a clock adapter; verify suspend semantics
on the production kernel and measure clock-rate tolerance. Neither a
software watchdog nor ordinary `steady_clock` proves real-time execution
under arbitrary process pause or arbitrary clock-rate skew.

The guarantee also excludes **work whose permit authorization preceded**
the deadline, even when its actual execution or external Kafka call begins
after the deadline because the owning thread was descheduled. The current
Supervisor accounts for an external effect after obtaining the short Lease
admission lock; authorization time is the check made *inside that lock*,
not the later Supervisor accounting increment, guard return or Kafka call.
The gate closes *new* authorizations but cannot cancel already authorized
work. If the
required guarantee is absolutely no overlapping Kafka side effects between
holders, introduce a broker/sink-enforced fencing epoch (for example, a
carefully specified Kafka transactional-producer identity/epoch) and prove
the publication/offset-commit and recovery semantics separately. Kubernetes
Lease state or Pod readiness alone cannot provide that stronger guarantee.

## Proposed module boundaries and transition rules

Keep clock/deadline policy inside the infrastructure-owned
`LeaseFencedPartitionOwnershipPermit`; keep HTTP/JSON and foreign-holder
observation in `KubernetesLeaseOwnershipAdapter`. Avoid new Lease, libcurl,
or Kubernetes types in the matching core.

1. On startup, the Kubernetes permit is not admitted until a verified Lease
   update succeeds. Record a local monotonic `last_confirmed_at` at successful
   completion, not at GET initiation. Compute the next deadline with checked
   duration arithmetic. Keep the corresponding generation/response identity
   so an earlier in-flight response cannot overwrite a newer observation.
   A confirmation decision must sample the monotonic clock **inside the
   Permit mutex**. The caller's `observed_at` sampled before waiting for
   that mutex cannot authorize renewal after the deadline; tests must block
   the lock across `deadline` and deliver a pre-deadline timestamp late.
2. A failed, ambiguous, malformed or conflict response may set
   `kLeaseUncertain`, but it **never extends the deadline**. A successful
   renewal after the deadline cannot restore the permit even when that
   response changes the Kubernetes Lease. A verified foreign current holder
   immediately transitions to irreversible `kSelfFenced`. **Any foreign
   holder observed by an already-confirmed local owner must also fence that
   owner, even when peer wall-clock arithmetic claims that holder expired**;
   it must not attempt to take the Lease back. The existing test
   `ExpiredForeignHolderCanAttemptLeasePatch` currently allows precisely
   this state and requires test-first revision if this stronger contract is
   accepted. Foreign acquisition is a separate *unpermitted candidate* flow.
3. `try_begin_external_admission()` must sample the monotonic clock and
   check/transition the deadline **under the same short mutex** that
   serializes Lease revocation with Supervisor effect admission. It may not
   retain this mutex across Kafka or Kubernetes I/O. `allows_processing()`
   must enforce the same expired-deadline semantics on the writer path;
   avoid an unsafe check-then-admit sequence or independently stale cached
   bool. If a non-blocking hot-path fast path is introduced, prove its
   ordering and deadline equality/race behavior and benchmark the overhead.
4. Run a separate cheap monotonic deadline evaluator/watchdog for prompt
   readiness, telemetry and Supervisor failure notification, independent of
   the synchronous network observer. The watchdog is **not** the sole
   admission guard. Preserve the first terminal reason, an irreversible
   `kSelfFenced` transition, and the existing `kFailing` external-effect
   drain semantics. Do not introduce self-join, lifecycle mutex -> observer
   callback, or Lease mutex -> Kafka I/O lock-order cycles.
5. Treat a backward-moving or unavailable injected clock as an unsafe
   observation. Never revive a deadline, and fail closed if elapsed time
   cannot be established. For testability, inject a small monotonic clock
   abstraction at the infrastructure boundary and use a deterministic fake
   clock in public Permit/Supervisor tests; do not add global mutable time.

## Cross-node Lease acquisition without absolute timestamp trust

Kubernetes `spec.renewTime` is written by a **holder client**, not a trusted
apiserver UTC clock. Follow the principle used by upstream client-go leader
election: use peer-record **changes** as evidence of renewal, and measure
their age with the contender's **local monotonic elapsed time**, not the
numerical difference between two pods' wall clocks.

For a nonempty foreign `holderIdentity`, record a first local observation of
the holder, Lease UID, `resourceVersion`, and renewal-record contents.
Reset the contender's conservative waiting interval on *every* observed
change, including changes that cannot be confidently classified. Do not
attempt takeover on the first GET even if the foreign `renewTime` appears
far in the past. Only consider conditional takeover after the same record
has been observed for the full **pinned and validated** Lease duration
**plus a justified clock-rate/skew-drift safety margin**; any missing/invalid
record or time
source is unknown, not evidence of expiry. The safe margin must be tied to
a documented clock-rate bound or operator-certified deployment assumption;
if no bound is available, prefer non-takeover over a fabricated guarantee.
Observations must be from fresh, consistent apiserver GETs or a gap-free
watch with an explicit freshness guarantee. Two reads of the same stale
cache are not proof that the holder stopped renewing. Reset observations
after watch gaps/410 Gone, errors, UID recreation or uncertain cache age.
`resourceVersion` is opaque: compare for equality/change, not as a clock or
numeric timestamp.
Require a pinned Lease duration (currently 15 seconds) that exceeds the
old owner's five-second self-fence window plus certified transport,
scheduling and clock-rate margins. A changed or too-short peer-supplied
`leaseDurationSeconds` (the current parser accepts even one second) is
unknown, not a safe authority for an accelerated takeover.
Absolute clock *offset* need not be bounded for this local-elapsed strategy,
but arbitrary **clock-rate skew** still prevents a finite-time guarantee.

For an empty/unheld Lease, a contender may attempt first acquisition under
a conditional update. For either branch, perform an optimistic update with
exact object UID and `resourceVersion` preconditions, ensure the apiserver
accepts only the expected current version, then validate the returned
holder, UID, resource version, Lease duration and renewal record before
granting the local
permit. A 409 conflict, transport timeout, ambiguous response or recreation
requires a fresh GET and renewed uncertainty; no assumed ownership.
An own-holder renewal should likewise use the response as the confirmed
holder, rather than treating any HTTP 2xx as proof. The existing Lease
payload does not contain `trading_session_id`, so proving remote session
identity requires a separately specified managed annotation or immutable
session marker. The `renewTime` written
in an update should be sampled **immediately before** the conditional write,
never before GET, and must not be used as cross-node expiry authority.
Even a valid success response can be **too old to establish fresh ownership**:
record monotonic PATCH dispatch and response-observation times and require
the maximum possible Lease age, including bounded transport/clock-rate
uncertainty, to be strictly below the pinned 15-second Lease duration with a
documented margin. This applies to **initial acquisition** (which has no
previous permit deadline) and renewals. An accepted PATCH whose response
arrives too late remains ambiguous locally; do not grant or resurrect a
permit even if the API server stored the update. A late remote mutation
must be handled by conservative future observation, not optimistic reuse.
Decision E retains version-conditional PATCH: implementation now sends atomic
JSON Patch `test` operations on the object UID and resourceVersion, not the
old merge-PATCH body. This **still requires** real API-server competing-writer
tests in a disposable isolated API server, including lost responses, 409
conflicts and UID recreation, before isolated safety signoff. Full-object
UPDATE/PUT is the fallback if PATCH
atomic conditions cannot be demonstrated.

The conservative observation interval favors **safety over availability**:
after a crash, a new pod may wait at least one full Lease duration after
its *first observation*. This is intentional, especially where absolute
clock offset is unknown. Keep the fixed partition mapping, unique
`holderIdentity` (Pod UID), one-owner admission and no-force-delete runbook
rules unchanged.

## Deterministic public RED test plan

The existing public Permit and Adapter test seams remain the primary unit
boundaries. Add a narrowly injected clock and fake HTTP response source only
if required for real adapter integration; don't expose private mutable
fields or create permanent sleep-based test infrastructure.

| Case | Required observable result |
| --- | --- |
| Last confirmed at `t0`; `now=t0+5s-epsilon` | Admission may succeed, subject to valid matching identity. |
| `now=t0+5s` without an observer callback | Writer and external-effect admission denied, `kSelfFenced`, stable deadline reason. |
| GET or PATCH blocks across `t0+5s` | Admission denied during the blocked operation; late 2xx cannot revive. |
| Renewal and admission race at the exact deadline | One serialized, auditable result; never a new effect after expiration. |
| Older response arrives after a newer observation | Neither stale response nor backward clock observation extends a deadline. |
| Renewal sampled before D waits for mutex until after D | The internally sampled decision time rejects the late renewal and stays fenced. |
| Existing Kafka effect spans the deadline | No **new** effect admitted; in-flight effect contract remains explicitly separate. |
| Foreign 15-second Lease, contender wall clock +20s | No immediate takeover; wait from local observed stability. |
| Foreign Lease renewed within observation window | Observation window resets; no takeover even with misleading UTC. |
| Foreign Lease duration is changed to one second | Do not shorten the pinned safe wait; stay unpermitted. |
| Cached GET or watch stream has an undetectable freshness gap | No takeover based solely on repeated stale RV. |
| Same foreign record unchanged for entire safe duration | One conditional takeover candidate; grant ownership only on validated update response. |
| Two contenders, CAS conflict / Lease UID recreation | At most one update wins the **same RV**; loser stays unpermitted and retries safely. This alone does not prove that a previous owner is already inactive. |
| Initial PATCH 2xx arrives after Lease lifetime | No bootstrap admission from a stale success; remain unpermitted. |
| PATCH succeeds on server but response is lost | No local admission without confirmation; avoid blind retry/replay. |
| Explicit static ownership mode | Requires certified exclusive policy; does not inherit a Kubernetes refresh deadline. |
| Time source unavailable / backwards / suspend-resume | Fail closed or refuse new admissions; never extend a deadline. |
| Previous owner observes *any* foreign holder, even apparently expired | Permanently self-fence; do not reclaim based on skewed wall-clock arithmetic. |

Run focused public unit RED->GREEN first, then the four Native CTest presets,
ASan/UBSan, focused TSan, deterministic concurrent takeover tests, and an
explicitly owned Kubernetes integration scenario. A pass from a fake clock
alone does not certify apiserver version-conflict behavior or in-flight Kafka
fencing. Before enabling this for production, record a bounded clock-rate
assumption, tested Lease duration / poll / request-timeout margins, production
CPU scheduling constraints and rollback procedures. `verifyAll` remains a
separate deployment-backed acceptance gate.

## References

- ADR 0010, `docs/adr/0010-fixed-matching-fleet-and-admission.md`.
- `matching-engine/src/partition_ownership_permit.cpp` and
  `matching-engine/src/kubernetes_lease_ownership_adapter.cpp`.
- `matching-engine/src/matching_runtime_supervisor.cpp` and
  `matching-engine/src/matching_main.cpp`.
- Kubernetes Lease API: https://kubernetes.io/docs/reference/kubernetes-api/coordination/lease-v1/
- Kubernetes Lease election/RV model:
  https://kubernetes.io/docs/concepts/cluster-administration/coordinated-leader-election/
- Kubernetes conditional update and `resourceVersion` rules:
  https://kubernetes.io/docs/reference/using-api/api-concepts/
- Upstream client-go leader-election clock-skew contract:
  https://pkg.go.dev/k8s.io/client-go/tools/leaderelection
- Linux suspend-aware monotonic clocks:
  https://man7.org/linux/man-pages/man2/clock_gettime.2.html
