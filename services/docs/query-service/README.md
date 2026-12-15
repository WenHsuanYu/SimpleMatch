# Query Service

`query-service` is the required Phase 1 read-side boundary. It owns its PostgreSQL schema and
consumes final `matching.events` and `account.lifecycle` facts in independent Kafka consumer
groups. No critical service calls Query, and the HTTP API never scans Kafka or reads another
service's database.
Local uses opaque bearer authentication and PostgreSQL reads. External OAuth/IdP, transport, multi-replica placement and optional onboarding are separately gated.

See the [external security specification](security-external-access-spec.md), [open decisions](security-decision-register.md), [Account semantics](account-summary-semantics-review.md) and [future implementation plan](../../../docs/plans/query-security-cache-implementation.md).

## Current HTTP security boundary

GET /api/v1/freshness requires an active registered QueryPrincipal with explicit operations-read. GET /api/v1/accounts/{accountId}/summary requires an explicit
Account Grant and verified returned identity. Denied and missing accounts return the same empty
404; malformed account UUIDs return 400 after authentication. Exact GET liveness/readiness endpoints
expose minimal health; opt-in POST rebuild retains its independent operator credential.
Require exact GET /api/v1/orders/{orderId} after trusted Order ownership and Account Grants.
Require exact GET /api/v1/orders/{orderId}/executions using that authorized parent and
validating every child Order/Account identity. Allow only the existing Market Reference GET
shape for every enabled QueryPrincipal, including Operations and no-grant D. Other management
routes and unapproved methods deny by default. Direct HTTP follows the same policy; no anonymous
compatibility mode exists. This Local Lab policy does not approve external publication.

Every HTTP-serving process requires a complete validated startup policy under
simplematch.query-service.security; it never generates credentials or reloads policy dynamically.
The selected Local Jupiter test provisions disposable private policy credentials. Supply approved verifier
properties through Spring Environment, never through public source or logs.
See [runtime configuration](../../../docs/reference/runtime-configuration.md)
and the source-owned Query security and Kubernetes policy tests below.
Apply the relevant L0–L3 acceptance level; Local application security does not establish external transport certification.

## Read APIs

The versioned API is rooted at `/api/v1`:

- `GET /orders/{orderId}` — current order lifecycle projection.
- `GET /orders/{orderId}/executions` — deterministic execution projections.
- `GET /accounts/{accountId}/summary` — latest Account lifecycle summary.
- `GET /market-reference/{tradingDay}/{venueMic}/{symbol}` — active artifact row.
- `GET /freshness` — source partition offsets and `READY`/`GAP_DETECTED` state.

All four business reads return `data` plus minimal `freshness.projectionState` from short
PostgreSQL `REPEATABLE READ` snapshots. Account checks its grant before transaction acquisition;
Order first establishes trusted ownership from the same durable row as its payload. Executions
requires that parent before reading and validating the collection; missing/denied parents return
404, while an authorized existing parent without executions returns an empty 200. Market validates
day/venue/symbol against its installed artifact row without Account Grants. These paths
read PostgreSQL directly. Required PostgreSQL/transaction
failures return an empty 503.
`NO_GAP_RECORDED` means only a nonempty recorded freshness set is all READY; it does not claim
source coverage or catch-up. Unprocessed READY Matching pins are not reported as processed offsets.
An unprocessed checkpoint marked GAP_DETECTED reports offset -1.
Full freshness remains restricted to operations-read `/freshness`.

The shared v1 business envelope does not contain raw checkpoint metadata.
Market's snapshot-associated Kafka diagnostics do not establish artifact currency or catch-up.

## CURRENT — HTTP authorization, consistency and test oracle

The enabled principal's immutable startup policy carries explicit Account
Grants and an independent operations-read permission. It does not inherit
identity from FIX, caller headers, an Account UUID, or a rebuild credential.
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
monotonic cross-request reads. Order authorization reads durable ownership
and details from the same row before checking the Account Grant. Execution
authorization reuses that parent, verifies every child belongs to the same
Order and Account, rejects the whole collection if even one child conflicts,
and permits an authorized empty collection. The Market route validates
trading day, venue, symbol and returned artifact identity without an
Account Grant. All four business routes use short read-only `REQUIRES_NEW`
`REPEATABLE READ` snapshots for response data and recorded freshness.

The source-owned regression suite is
[`QueryHttpSecurityIntegrationTest`](../../query-service/src/integrationTest/java/com/simplematch/queryservice/security/QueryHttpSecurityIntegrationTest.java),
[`QueryAccountSummaryHttpTest`](../../query-service/src/integrationTest/java/com/simplematch/queryservice/security/QueryAccountSummaryHttpTest.java),
[`QueryOrderHttpTest`](../../query-service/src/integrationTest/java/com/simplematch/queryservice/security/QueryOrderHttpTest.java),
[`QueryExecutionsHttpTest`](../../query-service/src/integrationTest/java/com/simplematch/queryservice/security/QueryExecutionsHttpTest.java),
[`QueryMarketHttpTest`](../../query-service/src/integrationTest/java/com/simplematch/queryservice/security/QueryMarketHttpTest.java),
[`QueryDirectHttpTest`](../../query-service/src/integrationTest/java/com/simplematch/queryservice/security/QueryDirectHttpTest.java),
and their snapshot/startup/negative-policy tests. These verify authorization
before selection, policy immutability and credential rejection, unknown
methods, operator separation, mixed-owner results, snapshot interleavings,
database failures. The independently selected
[Kubernetes policy-replacement owner](../../../tools/kubernetes-tests/src/testFixtures/java/com/simplematch/tools/kubernetes/KubernetesQueryPolicyReplacement.java)
verifies normal stop, effective policy transitions, retired credentials and
Account-source catch-up.

## Projection and rebuild contract

`V1__create_query_read_models.sql` creates the inbox, per-source checkpoints, order, execution,
Account summary, and active market-reference tables; V2 pins the retained Matching topic instance
and records its last event identity. Matching and final reference routing partitions are restricted
to 0–4 for the accepted five-owner topology. Matching assignment verifies delete-only retained
history beginning at zero, atomically pins all five partitions, and seeks the assigned partition
from its PostgreSQL next offset, not the Kafka group offset.
Each source fact claims exact event identity and payload hash, applies the read model, and
advances its checkpoint in one local transaction. The Matching listener accepts only ordered
`read_committed` delivery with a typed predecessor proof and compare-and-set of the same topic ID
and durable checkpoint. Physical offset holes from aborts and transaction markers are not lost
visible business events; an equivalent duplicate advances only an independently verified
predecessor or matches the exact committed retry identity. Direct unpinned Matching projection
requires canonical topic/partition and dense offsets beginning at zero in the current
implementation; its retirement is an approved design direction, not yet implemented.
The Matching listener stops on invalid authority or failed processing without acknowledging the
failed offset; uncertain ACK after PostgreSQL commit also stops delivery. Account lifecycle keeps
its existing gap policy. Operators reset reconstructible state with
`QueryProjectionRebuildService.resetForReplay()`, retaining the Matching topic pin and resetting
its local offsets for replay from zero. Same-name Kafka topic replacement is not a replay.

### Target Query projection design (not yet implemented)

Make [Verified Matching Read Authority](../../../GLOSSARY.md#consumer-contracts)
mandatory for Matching projection writes and any retained Matching recovery-state
mutations. Apply the same verified-only write boundary to Account, Persistence
and Gateway Matching Event consumers as a separately scoped cross-service change.
Retire the raw Matching write path after transferring its independent current-contract
assertions to the verified seam. Do not retain a compatibility overload or production
test-only bypass. Account lifecycle keeps its existing distinct source and recovery contract.

The owner confirmed PostgreSQL as the Matching recovery-position authority.
Retain the existing typed read position and transaction-before-ACK protocol.
Distinguish record offset, last processed offset, durable next offset, expected
next offset, Kafka committed next offset, and consumer position. No database
coordinate or public HTTP contract change is approved. The shared priorNext
rename to expectedNextOffset is approved as a separate mechanical change,
including its direct callers, not a broader consumer refactor.

Retire the Matching-specific recovery-state update only after confirming its
redundancy under the selected Local failure model and operator stop-before-reset
contract;
do not remove the shared GAP_DETECTED state or weaken Account lifecycle, HTTP
freshness, or operator rebuild contracts. Listener health is distinct from
application health and recorded freshness. Retain native Kafka recovery and
the stopping error handler with operator recovery after an actual stop.
Do not add custom automatic restart or projection health management.
Never restart a deliberately stopped listener during rebuild or shutdown.

The existing Local observability and tracing overlays include Query metrics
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
existing Query tests for redundant or low-value coverage and retain independent
current domain, security, and intentional recovery oracles. Trust supported mature
infrastructure contracts rather than retesting their internals. Keep native task
and deployed acceptance scope, deadlines, database privileges, schema/migrations
and Account lifecycle semantics except for explicitly approved changes. A focused
PASS is not deployed acceptance; retain actual Query catch-up evidence at
the applicable L0-L3 acceptance level and reuse compatible backend evidence.

The mounted market-reference artifact is checksum- and trading-day-verified through the shared
artifact contract before `QueryProjectionRebuildService.installMarketReference` replaces the active
day. Production opts into that install after migrations; local and test profiles keep it explicit.

## Security and deployment scope

Query uses an independently authorized PostgreSQL read model with inbox/checkpoint and rebuildable projections, a single Local Recreate Pod and non-owner Runtime credentials. [Restricted Runtime integration](../../query-service/src/integrationTest/java/com/simplematch/queryservice/store/QueryRestrictedRuntimeIntegrationTest.java) verifies six reconstructible tables reset under Runtime credentials and denies inbox UPDATE/TRUNCATE, owner DDL, cross-schema access, Flyway-history reads and SET ROLE. Query is not a synchronous dependency of Risk admission or Matching. External transport, production authorization lifecycle and integrated external acceptance remain separately gated.

## Verification

The currently selected deployed Query checks belong to
`RestingBuyKubernetesTest` and its source-owned Query HTTP/JDBC tests.
The selected R19 owner requires one Local `Recreate` Query Pod and
scales Query to zero with a bounded native Pod deletion wait and
zero-replica/no-Pod observation before policy replacement. The owner
trusts normal Kubernetes Pod lifecycle in a healthy isolated cluster
without forced deletion or node partitions.
Native Secret deletion/creation and rollout are followed by real HTTP
requests against the one-replica Deployment. The effective policy-version
header, changed Account grant, retained grants, disabled principal and all
retired credentials establish the new policy.
The full authorization matrix belongs to Query service integration tests;
the deployed check does not independently audit CNI routes or ReplicaSet internals.
Retired bearer credentials must not regain access. While Query is stopped,
synthetic Kafka Account lifecycle records provide separately observed
acknowledgements, partition/offset and EventID;
post-restart inbox/projection/checkpoint catch-up must agree with those
records. The synthetic publication is not proof of Account outbox or Debezium delivery.
For a focused Local deployed check, use
`./gradlew :tools:kubernetes-tests:kubernetesTest -PkubernetesScenario=resting-buy --no-daemon`
only after completing the [deployment preflight](../../../docs/development/development-workflow.md#deployment-tests)
and confirming the selected test's actual source and disposable resource
ownership. Apply the [Local acceptance policy](../../../docs/verification/local-production-like-certification.md).
