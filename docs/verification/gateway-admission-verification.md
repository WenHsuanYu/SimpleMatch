# Gateway admission verification

This page defines current Gateway operator admission, safety and verification boundaries. The accepted Local topology has five Matching owners. The current close-verification owner is Java/Jupiter `KubernetesTradingClose`; retired Shell runners are not executable certification entries.

QuickFIX Gateway operational code owns admission state, readiness evaluation, operator commands, audit records, automatic safety actions, and trading-day close coordination. Focused tests or old smoke records do not establish current-source complete Local verification. Dated observations and obsolete procedures remain in the [archive](archive/gateway-admission-historical-observations.md).

## Current implementation

The Gateway operations module is the application seam for trading admission. Its public behavior is
`status`, `open`, `pause-new-orders`, `interrupt-market`, and `close-day`, together with normalized
`TradingSystemObservation` reports. `TradingSystemStatusEvaluator` remains the single place that
turns Risk, Matching fleet, Kafka, and critical-consumer observations into open, pause, or interrupt
decisions.

The normalized observation interface is intentionally independent of Kubernetes and Kafka client
types. Issue #160 supplies production HTTP and Kafka adapters behind that interface without moving
transport types into the admission domain.

## Live observation implementation for issue #160

The Gateway now collects production observations through the existing
`TradingSystemObservation` seam. Risk exposes its startup-verified daily identity, every Matching
owner atomically publishes a runtime document, Kafka Admin supplies required topology and Matching
command-group commits, and each critical consumer exposes verified PostgreSQL durable source progress
plus durable quarantine state. An independent `read_committed` scan compares the retained Matching
event history with the critical consumers' durable next positions; critical consumer-group commits
and process-local offset caches are not progress authorities after a restart. The Gateway normalizes
those transport-specific facts and leaves all readiness
policy in `TradingSystemStatusEvaluator`; there is still only one admission state machine.

The Matching status sidecar serves only an `emptyDir` observation volume mounted read-only, not the
PVC that contains baseline metadata. Matching requests (five for current
`LOCAL_5_400`, fifteen for retained Standard) and the remote critical-consumer
requests run concurrently. A single request is bounded to one second and the complete observation
is bounded to three seconds, which must remain shorter than the five-second freshness threshold.
Collection and stale monitoring use separate scheduler threads. Missing, malformed, incomplete, or
timed-out input therefore cannot refresh readiness: the last complete observation expires and the
existing automatic safety action pauses new orders.

Trading identity comparison belongs to Risk and Matching: each Matching owner must report its
actual session, artifact, schema, algorithm, and image identity for comparison with Risk's verified
daily identity. Kafka and critical-consumer observations have no trading identity field and require
no independent full trading identity attestation. Adapters must not copy Risk identity into those
observations. Kafka supplies availability, topology, and progress; consumers supply progress,
freshness, pending ages, and quarantine state. Existing event validation and conflict handling remain
required. Consumer-detected processing conflicts surface through durable quarantine; the Kafka
Admin API alone cannot prove that no event ID/payload conflict has ever occurred.
The historical source-aligned PRE_OPEN-to-explicit-open smoke below satisfied
the deployed admission criterion for that recorded source and topology only.
It does not establish current five-owner Local admission certification.
Remote delivery status was separately tracked in #160, and the historical
business-command requirement in #162 was a distinct verification scope.

Matching command progress comes from Kafka's acknowledged offsets for
`matching-partition-consumer-0` through the last partition in the selected
profile (ordinal 4 for Local, ordinal 14 for historical Standard). Native
`next_commit_offset` is only a pending commit candidate: it legitimately becomes `null` after
acknowledgement and must never stand in for the domain's `committedOffset`. All selected-profile group reads
start before the adapter waits for results. Missing committed progress for a non-empty command log
fails closed; neither a pending candidate nor the log end is substituted for missing evidence.

The local Kubernetes overlay uses a 23:59 lab session close time so a fresh admission smoke can run
after the real-market 13:30 cutoff. Automatic close, the independent stale monitor, and all freshness
limits remain enabled; other overlays keep the normal session policy. This local window does not
certify the production close schedule or authorize automatic opening.

The older certification-side collector remains test infrastructure. It is not called by the
production adapter and cannot publish on behalf of a running Gateway.

### Live-enabled startup and ownership observations

The live status HTTP client owns its JSON-tree parser independently of Spring MVC's JSON binding.
Its composition therefore does not require a framework-provided Jackson 2 `ObjectMapper` bean.
`QuickFixGatewayLiveObservationApplicationTest` starts the live-enabled application composition
with only polling and delivery-plane ports isolated; it does not substitute the document client or
the deadline-bound collector.

Matching's process `runtime_state` is not an admission permission. A previously confirmed owner
can remain process-ready during the existing five-second lease-renewal uncertainty grace period,
while its current `ownership_permitted` fact is false. The encoder preserves false ownership and
recovery facts rather than throwing on that combination. The Gateway still rejects unsafe
admission through its existing evaluator, and native self-fencing deadlines remain unchanged.

Current deployment admission remains subject to fresh source-bound smoke execution and evidence. Historical attempts are retained in the [archive](archive/gateway-admission-historical-observations.md).

Current deployed-admission smoke requires a fresh source-bound run with run-owned cleanup. Historical run details and results are in the [archive](archive/gateway-admission-historical-observations.md).

## Module and seam design

No new Gradle subproject or standalone coordination service is introduced.

The Gateway operations module remains the deep module that hides admission state transitions,
consecutive-ready checks, automatic safety actions, close retry behavior, and audit recording behind
its existing application interface. A package-private `TradingSessionCloseCoordinator` owns only the
process-local close-request lifecycle: pinning the first usable trading-session identity, applying a
bounded retry schedule, and stopping retries after either acceptance or a permanent failure.

Risk Admission owns deterministic Open and Close Barrier construction and durable outbox
publication. The cross-service seam exposes only the operation the Gateway needs: request closure of
one trading session. Production uses the existing Risk gRPC channel through
`TradingSessionClosePort`; Risk maps that RPC to the existing `TradingSessionBarrierService`.

The Gateway never constructs Matching commands and never writes Risk's outbox. Risk remains the
publisher of Close Barriers and Matching remains their consumer.

## Close workflow

Closing a trading day has two ordered responsibilities:

1. Stop new-order and cancellation admission by moving the Gateway to `CLOSED`.
2. Request Risk to durably persist the deterministic Close Barrier set for
   the selected topology (partitions 0–4 for Local; 0–14 for Standard).

The first responsibility is fail-closed and is never rolled back if the second responsibility is
temporarily unavailable. The first usable trading-session identity is pinned for the process-local
close request so a later observation cannot redirect a retry to another session.

The Risk close request is idempotent. The Gateway gRPC adapter classifies only statuses that are safe
to retry, such as `UNAVAILABLE` and `DEADLINE_EXCEEDED`, as temporary. Risk maps only explicit
persistence or transaction availability failures to `UNAVAILABLE`; data-integrity and unexpected
server failures remain `INTERNAL`, while an invalid trading-session request remains
`INVALID_ARGUMENT`. Retry attempts are bounded and spaced by the close coordinator. Permanent
failures stop automatic retry while Gateway admission remains `CLOSED`.

Automatic session-end close and explicit `close-day` use the same close workflow. The scheduled
`monitor()` path owns pending close retries. Read-only `status()` does not perform network calls or
advance the retry state.

A successful Risk close request means Risk accepted durable publication responsibility; it does not
mean every downstream consumer has already drained. The current selected
`KubernetesTradingClose` verifies the terminal event's durable business outcome,
not a complete all-partition critical-consumer backlog drain. Publication,
consumer drain and restart convergence require independently scoped evidence
before any broader certification claim.

## Readiness and state behavior

The admission contract remains:

- `PRE_OPEN` rejects new orders and cancellations.
- `OPEN` accepts new orders and cancellations.
- `NEW_ORDERS_PAUSED` rejects new orders while retaining **Gateway-level**
  cancellation ingress. This does not by itself prove end-to-end cancellation:
  current Risk `admitCancel` also checks CDC backpressure before journaling.
  See the [source-aligned limitation](../../services/docs/platform/gateway-admission-operations.md).
- `MARKET_INTERRUPTED` rejects both new orders and cancellations.
- `CLOSED` rejects both and cannot reopen in the current Gateway process.
- `open` requires three consecutive fresh `OPEN_ELIGIBLE` observations and an explicit operator
  command.
- previous qualification is discarded when the preceding observation has become unsafe or expired,
  including a reporting gap with no monitor cycle; status queries do not create qualifying checks.
- recovery never opens automatically.
- status older than five seconds requires a new-order pause.
- an oldest pending critical event warns at 30 seconds and requires a pause at 120 seconds.
- Risk/Matching identity, schema, artifact, algorithm, or image disagreement requires interruption.
  Kafka topology, critical-consumer quarantine, and reported deterministic payload conflicts also
  require interruption according to the existing evaluator.
- zero market activity is valid when committed and end offsets agree and no pending-event age
  exists.

A Gateway process that starts after the configured session close time remains fail-closed: the next
fresh observation or monitor cycle closes admission and requests the same Risk-owned idempotent close
workflow. It does not require a prior `OPEN` transition.

## Verification seams

Tests verify behavior through stable interfaces rather than implementation details:

- `GatewayOperationalController` for operator commands, automatic protection, query behavior,
  close scheduling, and no-auto-reopen behavior;
- `TradingSessionCloseCoordinator` for identity pinning and bounded retry;
- the Risk gRPC adapter for temporary versus permanent transport failure classification;
- `TradingSessionBarrierService` for deterministic durable barrier insertion;
- FIX ingress through `GatewayAdmissionGate` for state-dependent new-order and cancellation
  admission; and
- the selected Kubernetes trading-close verification for terminal outcome,
  plus independent Kafka publication, Matching closure and critical-consumer
  drain acceptance where explicitly required.

Focused tests cover successful close, retry after a temporary Risk failure, bounded retry,
permanent-failure termination, repeated close, automatic session-end close, restart after session
end, close ordering, and side-effect-free status queries.

The retired Shell close runner and its deployment evidence are in the [archived admission record](archive/gateway-admission-historical-observations.md); only the current Java/Jupiter owner can establish a new verdict.

## Completion gate

The following are the **historical Issue #135** closure criteria, recorded
for its original fifteen-owner deployment. Their old partition count is not
the accepted `LOCAL_5_400` gate; current Local close verification must
exercise the selected five partitions using `KubernetesTradingClose` and
source-aligned evidence, without inferring PASS from the original run.

- the close workflow is wired through the owned Risk transport without duplicating barrier logic;
- focused QuickFIX Gateway and Risk tests pass;
- the existing state-machine, stale-status, lag, mismatch, zero-activity, audit, and ingress tests
  remain green;
- original deployment certification proves its historical close workflow reaches all 15 Matching partitions
  and drains the required critical consumers;
- repository static analysis, Flyway checks, documentation checks, and `git diff --check` pass; and
- GitHub Actions for the final pull-request head pass.

The #135 evidence remains scoped to close coordination. Issue #160 separately owns production live
observation and its deployed PRE_OPEN-to-explicit-open smoke; neither claim implies external
production promotion.
