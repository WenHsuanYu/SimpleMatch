# Gateway admission verification

This page defines current Gateway operator admission, safety and verification boundaries. The accepted Local topology has five Matching owners. The current close-verification owner is Java/Jupiter `MarketDataAndCloseVerifier`; retired Shell runners are not executable certification entries.

QuickFIX Gateway operational code owns admission state, readiness evaluation, operator commands, audit records, automatic safety actions, and trading-day close coordination. Focused tests do not establish complete Local verification.

## Current implementation

The Gateway operations module is the application seam for trading admission. Its public behavior is
`status`, `open`, `pause-new-orders`, `interrupt-market`, and `close-day`, together with normalized
`TradingSystemObservation` reports. `TradingSystemStatusEvaluator` remains the single place that
turns Risk, Matching fleet, Kafka, and critical-consumer observations into open, pause, or interrupt
decisions. The Controller also owns the bounded progress-aware Local policy for an already OPEN gate.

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
those transport-specific facts before the Controller evaluates readiness and bounded progress;
there is still only one admission state machine.

The Matching status sidecar serves only an `emptyDir` observation volume mounted read-only.
All selected Matching owner requests and the remote
critical-consumer requests run concurrently. `FIVE_PARTITIONS` is the Local profile;
`FIFTEEN_PARTITIONS` is supported for offline Staging/Production verification only. Default request and collection timeouts are one and
three seconds respectively. The default freshness bound is five seconds; the Local profile
uses eight seconds for freshness and stall, and twelve seconds for continuous backlog.
The [runtime configuration contract](../reference/runtime-configuration.md)
defines the accepted timing envelope and its component-evidence limitations.
Collection and stale monitoring use separate scheduler threads. Missing, malformed, incomplete, or
timed-out input invalidates the current collection and interrupts both ingress paths; confirmed
durable quarantine still interrupts the market. A reporting gap independently triggers expiry.

Trading identity comparison belongs to Risk and Matching: each Matching owner must report its
actual session, artifact, schema, algorithm, and image identity for comparison with Risk's verified
daily identity. Kafka and critical-consumer observations have no trading identity field and require
no independent full trading identity attestation. Adapters must not copy Risk identity into those
observations. Kafka supplies availability, topology, and progress; consumers supply progress,
freshness, pending ages, and quarantine state. Existing event validation and conflict handling remain
required. Consumer-detected processing conflicts surface through durable quarantine; the Kafka
Admin API alone cannot prove that no event ID/payload conflict has ever occurred.

Matching command progress comes from Kafka's stable acknowledged offsets for the single
`matching-partition-consumer` group, one offset per selected command partition. Native
`next_commit_offset` is only a pending commit candidate: it legitimately becomes `null` after
acknowledgement and must never stand in for the domain's `committedOffset`. One group read must
return the complete expected partition set. Missing committed progress, even on an empty command
log, fails closed; only authorized fresh-session provisioning initializes explicit zero offsets.

Trading sessions close only through explicit authorized operator closure (`POST /operations/close-day`)
rather than a wall-clock cutoff. The independent stale monitor, backlog/integrity protections, and
explicit manual `OPEN` requirements remain enabled across all overlays.

The older certification-side collector remains test infrastructure. It is not called by the
production adapter and cannot publish on behalf of a running Gateway.

### Live-enabled startup and runtime observations

The live status HTTP client owns its JSON-tree parser independently of Spring MVC's JSON binding.
Its composition therefore does not require a framework-provided Jackson 2 `ObjectMapper` bean.
`QuickFixGatewayLiveObservationApplicationTest` starts the live-enabled application composition
with only polling and delivery-plane ports isolated; it does not substitute the document client or
the deadline-bound collector.

Under [ADR-0023](../adr/0023-native-matching-lifecycle-and-kafka-recovery.md), Matching
reports actual runtime and partition state, recovery completion and process identity.
Process readiness alone cannot grant admission. Gateway admission requires fresh, consistent
readiness and durable progress across the existing sources. A healthy replacement alone does
not revoke OPEN (Q6); expired or unsafe evidence, regressed durable progress and source or
trading identity conflicts still invoke the existing protective policy. The target lifecycle
still requires integrated deployment verification.

Current deployed-admission smoke requires a source-bound run with run-owned cleanup.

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
   the selected topology (partitions 0–4).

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
`MarketDataAndCloseVerifier` verifies the terminal event's durable business outcome,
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
- `open` requires three consecutive fresh `OPEN_ELIGIBLE` observations, authoritative Risk
  reconciliation, and an explicit operator command. Revalidate after the approval audit
  commits; only an actual transition records completed OPEN. A failed attempt cannot grant
  permission to resubmit the original command.
- previous qualification is discarded when the preceding observation has become unsafe or expired,
  including a reporting gap with no monitor cycle; status queries do not create qualifying checks.
- a healthy Matching incarnation change alone preserves OPEN. After an actual pause or
  interruption, recovery requires authoritative reconciliation, fresh qualifying observations
  and explicit operator OPEN. A Gateway restart does not restore prior OPEN authorization.
- status older than the configured freshness bound (five seconds by default, eight seconds
  in the Local profile) requires a
  new-order pause; a failed live collection interrupts both ingress paths.
- only during Local OPEN, Matching and critical-consumer backlog may remain OPEN within
  the eight-second stall and twelve-second continuous-backlog windows. The latter are
  conservative critical-consumer limits, not downstream latency measurements.
  Only a newer comparable durable cursor advance renews the stall window; a visible
  event alone does not. The critical-consumer witness is the first unprocessed
  committed-visible event offset plus one, or durable-next if no such event exists.
  It is neither Kafka LSO nor an event count or age. Unverified progress, physical
  exhaustion or missing Native capacity evidence requires PAUSE.
- PRE_OPEN, explicit reopen and non-Local environments require caught-up progress.
- Automatic PAUSE and INTERRUPT retain one bounded diagnostic log at the decision
  timestamp. The previous and reported normalized source facts are distinguished
  so a late caught-up report cannot obscure an expired prior backlog window.
  Monitor and collection-failure transitions identify the last observation and
  absence of a new report. Untrusted history is identified explicitly. Critical
  visible-witness positions and observed pending age are not physical LEO or
  complete oldest-source age. The log omits payloads and adapter reason strings,
  has no telemetry dependency, and does not replace the durable operation audit.
  Immutable decision facts are captured under the authority lock, but formatting
  and log emission occur after releasing it. A blocked diagnostic sink cannot
  prevent another controller call from applying a protective transition.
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
- FIX ingress through `AdmissionGate` for state-dependent new-order and cancellation
  admission; and
- the selected Kubernetes trading-close verification for terminal outcome,
  plus independent Kafka publication, Matching closure and critical-consumer
  drain acceptance where explicitly required.

Focused tests cover successful close, retry after a temporary Risk failure, bounded retry,
permanent-failure termination, repeated close, automatic session-end close, restart after session
end, close ordering, and side-effect-free status queries.


## Completion gate

Use the selected five-partition `MarketDataAndCloseVerifier` scenario. Verify the
owned Risk transport without duplicate barrier logic, close barriers reaching
all five Matching owners, and required critical consumer drain. Keep focused
Gateway/Risk state-machine, stale-status, lag, mismatch, zero-activity, audit
and ingress tests. Apply the current Local acceptance policy; closing
coordination is distinct from deployed PRE_OPEN-to-explicit-open admission
and external production promotion.
