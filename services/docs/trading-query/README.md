# Trading Query

`trading-query` is the required Phase 1 read-side boundary. It owns its PostgreSQL schema and
consumes final `matching.events` and `account.lifecycle` facts in independent Kafka consumer
groups. No critical service calls Trading Query, and the HTTP API never scans Kafka or reads another
service's database.
Local uses opaque bearer authentication and PostgreSQL reads. External OAuth/IdP, transport, multi-replica placement and optional onboarding are separately gated.

See the [external security specification](security-external-access-spec.md), [open decisions](security-decision-register.md), [Account semantics](account-summary-semantics-review.md) and [future implementation plan](../../../docs/plans/query-security-cache-implementation.md).

## Current HTTP security boundary

GET /api/v1/freshness requires an active registered QueryPrincipal with explicit operations-read. GET /api/v1/accounts/{accountId}/summary requires an explicit
Account Grant and verified returned identity. GET /api/v1/accounts/{accountId}/capacity applies
the same grant check to the selected trading day's capacity. Denied and missing accounts return the same empty
404; malformed account UUIDs return 400 after authentication. Exact GET liveness/readiness endpoints
expose minimal health.
Require exact GET /api/v1/orders/{orderId} after trusted current-day Order ownership and Account Grants.
Require exact GET /api/v1/orders/{orderId}/executions using that authorized parent and
validating every child Order/Account/day identity. Account execution history requires its own
explicit Account Grant, independent of the parent order. Allow only the existing Market Reference GET
shape for every enabled QueryPrincipal, including Operations and no-grant D. Other management
routes and unapproved methods deny by default. Direct HTTP follows the same policy; no anonymous
compatibility mode exists. This Local Lab policy does not approve external publication.

Every HTTP-serving process requires a complete validated startup policy under
simplematch.trading-query.security; it never generates credentials or reloads policy dynamically.
The selected Local Jupiter test provisions disposable private policy credentials. Supply approved verifier
properties through Spring Environment, never through public source or logs.
See [runtime configuration](../../../docs/reference/runtime-configuration.md)
and the source-owned Trading Query security and Kubernetes policy tests below.
Apply the relevant L0–L3 acceptance level; Local application security does not establish external transport certification.

## Read APIs

The versioned API is rooted at `/api/v1`:

- `GET /orders/{orderId}` — approved trading day's order lifecycle, including cancellation/expiry.
- `GET /orders/{orderId}/executions` — current-day parent's deterministic executions.
- `GET /accounts/{accountId}/executions` — retained executions, independent of parent orders.
  Required inclusive ISO dates `from` and `to`; optional paired `venueMic`/`symbol`,
  `side` (`SIDE_BUY` or `SIDE_SELL`), zero-based `page` (default 0) and `size`
  (1–100, default 50). Invalid filters return 400. Results sort by trading day descending,
  then execution UUID ascending; separate pages are not a shared snapshot of a changing dataset.
- `GET /accounts/{accountId}/summary` — latest Account lifecycle summary.
- `GET /accounts/{accountId}/capacity` — latest Account-owned daily buy-limit snapshot for
  the selected day, including revision and exact decimal TWD amounts.
- `GET /freshness` — source partition offsets and `READY`/`GAP_DETECTED` state.

Public market reference, pre-trade quotes, and instrument listings are owned by Market Data Service
(`ListInstruments`, `GetMarketDataSnapshot`, `SubscribeMarketDataSnapshots`).

Business reads return `data` plus minimal `freshness.projectionState` from short
PostgreSQL `REPEATABLE READ` snapshots. Account summary, capacity and history check grants before transaction acquisition;
Order first establishes trusted ownership from the same durable row as its payload. Executions
requires that parent before reading and validating the collection; missing/denied parents return
404, while an authorized existing current-day parent without executions returns an empty 200.
Prior-day orders return 404. The selected day is `SIMPLEMATCH_TRADING_DAY`, never wall time;
missing day authority or an authorized legacy order with unknown day returns 503. Capacity with no
snapshot for the selected day returns 404, not an invented zero or a previous-day balance. History does not
depend on this selected day. These paths
read PostgreSQL directly. Required PostgreSQL/transaction
failures return an empty 503.
`NO_GAP_RECORDED` means only a nonempty recorded freshness set is all READY; it does not claim
source coverage or catch-up. Unprocessed READY Matching pins are not reported as processed offsets.
An unprocessed checkpoint marked GAP_DETECTED reports offset -1.
Full freshness remains restricted to operations-read `/freshness`.

The shared v1 business envelope does not contain raw checkpoint metadata.

## CURRENT — HTTP authorization, consistency and test oracle

The enabled principal's immutable startup policy carries explicit Account
Grants and an independent operations-read permission. It does not inherit
identity from FIX, caller headers or an Account UUID.
An absent, malformed, expired, disabled or unknown bearer credential returns
401 with the expected challenge. Authenticated but unapproved routes or
methods fail closed; an ungranted or missing resource is a concealed empty
404, and a malformed canonical Account/Order UUID returns empty 400 only
after authentication. Broken PostgreSQL/transaction access, mismatched
durable identities, or any inconsistent Execution collection return empty
503. Sensitive success returns 200 with `Cache-Control: no-store`.

Spring Security's native Bearer converter owns token extraction. A narrow
authentication-converter adapter preserves the existing single-header limit,
space compatibility and sanitized challenge; the immutable local policy owns
canonical opaque-token verification and grants. No remote OAuth provider is introduced.

Account Summary checks its explicit grant before acquiring a PostgreSQL
connection and verifies returned Account identity. It represents the latest
applied **reservation-related** lifecycle projection, not account-wide
cash, available trading capacity, a comparable per-account revision, or
monotonic cross-request reads. The separate capacity read exposes Account's daily ledger revision,
not a Query-generated revision or real-time admission decision. See [Account semantics](account-summary-semantics-review.md).
Order authorization reads durable ownership
and details from the same row before checking the Account Grant. Nested Execution
authorization reuses that current-day parent, verifies every child belongs to the same
Order, Account and day, and rejects the whole collection on conflict.
Account execution history instead validates the returned account and filters directly.
Business routes use short read-only `REQUIRES_NEW`
`REPEATABLE READ` snapshots for response data and recorded freshness.

The source-owned regression suite is
[`QueryHttpSecurityIntegrationTest`](../../trading-query/src/integrationTest/java/com/simplematch/tradingquery/security/QueryHttpSecurityIntegrationTest.java),
[`QueryAccountSummaryHttpTest`](../../trading-query/src/integrationTest/java/com/simplematch/tradingquery/security/QueryAccountSummaryHttpTest.java),
[`QueryOrderHttpTest`](../../trading-query/src/integrationTest/java/com/simplematch/tradingquery/security/QueryOrderHttpTest.java),
[`QueryExecutionsHttpTest`](../../trading-query/src/integrationTest/java/com/simplematch/tradingquery/security/QueryExecutionsHttpTest.java),
[`QueryDirectHttpTest`](../../trading-query/src/integrationTest/java/com/simplematch/tradingquery/security/QueryDirectHttpTest.java),
and their snapshot/startup/negative-policy tests. These verify authorization
before selection, policy immutability and credential rejection, unknown
methods, mixed-owner results, snapshot interleavings,
database failures. The Kubernetes acceptance suite under `tests/kubernetes`
verifies normal stop, effective policy transitions, retired credentials and
Account-source catch-up.

## Projection and recovery contract

`V1__create_query_read_models.sql` creates the inbox, per-source checkpoints, order, execution,
and Account summary tables, pins the retained Matching topic instance
and records its last event identity. V5 permits the full supported physical range 0–14.
The deployment-selected topology restricts Matching and final reference routing to 0–4 in Local
or 0–14 in Staging/Production. Matching assignment verifies the actual topic count and delete-only
retained history beginning at zero, atomically pins the complete selected partition set, rejects a
different existing pinned topology, and seeks the assigned partition
from its PostgreSQL next offset, not the Kafka group offset.
Each source fact claims exact event identity and payload hash, applies the read model, and
advances its checkpoint in one local transaction. The Matching listener accepts only ordered
`read_committed` delivery with a typed predecessor proof and compare-and-set of the same topic ID
and durable checkpoint. Physical offset holes from aborts and transaction markers are not lost
visible business events; an equivalent duplicate advances only an independently verified
predecessor or matches the exact committed retry identity. Every Matching projection write
requires verified read authority. Physical offsets
may contain holes; PostgreSQL's durable checkpoint determines the next seek.
The Matching listener stops on invalid authority or failed processing without acknowledging the
failed offset; uncertain ACK after PostgreSQL commit also stops delivery. Reservation lifecycle
transport gaps keep their existing policy. Ordinary recovery retains durable facts, source identities and
checkpoints. Same-name Kafka topic replacement is not a replay.
V4 adds the daily capacity projection, keyed by Account and trading day. Its source revision
advances only by the next revision after an initial full snapshot; the existing inbox handles exact
event retries. Known invalid capacity events roll back and record recovery-required state without
acknowledging the failed offset. Native listener stop prevents a later ACK from skipping that
failure; transient transaction or uncertain ACK failures stop without inventing a revision gap.
Capacity events do not overwrite reservation summaries.
The Runtime role cannot delete inbox, checkpoint, order, execution, capacity or account-summary
rows. Execution facts are
append-only; exact event retries do not insert a second leg. Trading day comes from the verified
Matching event artifact identity; observation timestamps are not trade dates.
Order updates preserve immutable account/instrument/side and known trading day.

For upgrades with pre-existing undated rows, V3 retains every fact and requires trading day
on new writes. A verified subsequent event may establish an unknown order's day only for the
same immutable identity. An authorized account with any undated execution returns empty 503
for history, not a falsely complete subset. Before enabling affected historical reads or
permitting session cleanup, reconcile legacy dates at an authorized quiesced boundary.
Use exact retained verified events, or owner-only native maintenance matching execution event ID,
payload hash and immutable fill facts against Trade Ledger trades/fills. For an undated order,
use exact retained event identity or corroborated original accepted admission and reservation
identity/day. Require unique consistent matches, update only the missing day and preserve all
facts; unresolved or ambiguous rows remain an incident. Do not infer from observation time,
current configuration or UUID, or grant cross-schema access to Trading Query.

The same [Verified Matching Read Authority](../../../GLOSSARY.md#consumer-contracts)
boundary for Account, Trade Ledger and Gateway is a separate cross-service change.
Account lifecycle retains its distinct source and recovery contract.

Matching checkpoints advance monotonically under the pinned source identity.
A failed predecessor CAS rolls back the projection and stops the listener without
mutating the checkpoint. Existing GAP_DETECTED checkpoints remain fail-closed;
Account lifecycle recovery and HTTP freshness retain their existing semantics.
Listener health is distinct from application health and recorded freshness.
Use native Kafka recovery and the stopping error handler; operators diagnose and
reconcile an actual stop before restarting from the durable checkpoint.
Do not add custom automatic restart or projection health management.
Never restart a deliberately stopped listener during shutdown.

The existing Local observability and tracing overlays include Trading Query metrics
and tracing export. Reuse the native Spring Boot and Spring Kafka
instrumentation and existing optional Prometheus/Grafana and Collector/Tempo.
Preserve management-route authorization, bounded diagnostic resources and
telemetry-independent business behavior. Expanded deployed qualification
belongs to the existing observability issues, not projection reduction.

For this toy project's current Local scope, prefer deletion to replacement,
native infrastructure to custom orchestration, and the smallest sufficient
regression suite to repeated checks at multiple levels. Do not add capabilities,
abstractions, or maintenance obligations for hypothetical future deployments.

Choose the smallest decisive test seam for each SimpleMatch-owned contract.
Use real Kafka where source authority, delivery, and ACK integration are at issue,
real restricted PostgreSQL for durable mutation and transaction invariants, and
HTTP with PostgreSQL for authorization and consistent read snapshots. HTTP fixture
state may be prepared in test-only SQL without granting production writers a second
Matching authority path. Mocked authority can exercise a database invariant but is
not evidence of real Kafka delivery.

Apply the [test lifecycle policy](../../../docs/development/development-workflow.md#test-lifecycle):
retire all transition-only tests and exclusive fixtures after verification; review
existing Trading Query tests for redundant or low-value coverage and retain independent
current domain, security, and intentional recovery oracles. Trust supported mature
infrastructure contracts rather than retesting their internals. Keep native task
and deployed acceptance scope, deadlines, database privileges, schema/migrations
and Account lifecycle semantics except for explicitly approved changes. A focused
PASS is not deployed acceptance; retain actual Trading Query catch-up evidence at
the applicable L0-L3 acceptance level and reuse compatible backend evidence.

## Security and deployment scope

Trading Query uses independently authorized durable PostgreSQL projections, two `RollingUpdate` Pods (`maxUnavailable: 0`, `maxSurge: 1`) and non-owner Runtime credentials. [Restricted Runtime integration](../../trading-query/src/integrationTest/java/com/simplematch/tradingquery/store/QueryRestrictedRuntimeIntegrationTest.java) verifies current writes and denies inbox UPDATE/TRUNCATE, owner DDL, cross-schema access, Flyway-history reads and SET ROLE. Trading Query is not a synchronous dependency of Risk admission or Matching. External transport, production authorization lifecycle and integrated external acceptance remain separately gated.

## Verification

The currently selected deployed Trading Query checks belong to
`BackendAcceptanceKubernetesTest` and its source-owned Trading Query HTTP/JDBC tests.
The selected R19 owner runs with Trading Query's `RollingUpdate` Deployment (2 replicas) and verifies normal stop, catch-up, and query read availability without scaling Trading Query to zero. The owner
trusts normal Kubernetes Pod lifecycle in a healthy isolated cluster
without forced deletion or node partitions.
Native Secret deletion/creation and rollout are followed by real HTTP
requests against the two-replica `RollingUpdate` Deployment. The effective policy-version
header, changed Account grant, retained grants, disabled principal and all
retired credentials establish the new policy.
The full authorization matrix belongs to Trading Query integration tests;
the deployed check does not independently audit CNI routes or ReplicaSet internals.
Retired bearer credentials must not regain access. While Trading Query is stopped,
synthetic Kafka Account lifecycle records provide separately observed
acknowledgements, partition/offset and EventID;
post-restart inbox/projection/checkpoint catch-up must agree with those
records. The synthetic publication is not proof of Account outbox or Debezium delivery.
For a focused Local deployed check, use
`./gradlew :tests:kubernetes:kubernetesTest --no-daemon`
only after completing the [deployment preflight](../../../docs/development/development-workflow.md#deployment-tests)
and confirming the selected test's actual source and disposable resource
ownership. Apply the [Local acceptance policy](../../../docs/verification/local-production-like-certification.md).
