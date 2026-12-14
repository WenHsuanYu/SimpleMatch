# Query Service

`query-service` is the required Phase 1 read-side boundary. It owns its PostgreSQL schema and
consumes final `matching.events` and `account.lifecycle` facts in independent Kafka consumer
groups. No critical service calls Query, and the HTTP API never scans Kafka or reads another
service's database.
This maintained service contract is evaluated for **Local only**. The historical
external Query HTTP transport, OAuth/IdP and multi-replica placement
plans do not block the current Local five-owner read-side tests. Query Redis Cache is retired.
No external promotion or runtime PASS is implied by their documentation.

The [Query security and cache specification](security-external-access-spec.md) records the
conditionally approved target architecture, with a [decision register](security-decision-register.md),
[Account semantics review](account-summary-semantics-review.md), and
[phased implementation plan](../../../docs/plans/query-security-cache-implementation.md).
**CURRENT — implemented Phase 1 routes:** QS1-01 establishes opaque bearer
authentication and operations-only Freshness; QS1-02 grants access to Account
Summary; QS1-03 enforces durable Order ownership; QS1-04 requires an authorized
parent and a complete consistent Execution collection; QS1-05 makes approved
Market Reference GET available to every enabled Query Principal without an
Account Grant. Detailed implementation records are available in the archive:
[QS1-01](archive/opaque-authentication.md),
[QS1-02](archive/account-read-authorization.md),
[QS1-03](archive/order-read-authorization.md),
[QS1-04](archive/execution-read-authorization.md) and
[QS1-05](archive/market-read-authorization.md) evidence; their combined
current contract and executable checks are maintained below.
The selected [Kubernetes Query policy replacement test](../../../tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryPolicyReplacement.java)
owns current Local credential replacement and recovery checks. External
transport phases and optional client onboarding are separately gated,
not prerequisites to Local-only certification.
The [certification integration contract](certification-integration.md) connects
private route-specific fixture credentials to collectors and placement observers;
focused tool/PostgreSQL checks do not replace full deployed acceptance.

## Current HTTP security boundary

QS1-01 enables GET /api/v1/freshness only for an active registered QueryPrincipal with explicit
operations-read. QS1-02 enables exact GET /api/v1/accounts/{accountId}/summary with an explicit
Account Grant and verified returned identity. Denied and missing accounts return the same empty
404; malformed account UUIDs return 400 after authentication. Exact GET liveness/readiness endpoints
expose minimal health; opt-in POST rebuild retains its independent operator credential.
QS1-03 enables exact GET /api/v1/orders/{orderId} after trusted Order ownership and Account Grants.
QS1-04 enables exact GET /api/v1/orders/{orderId}/executions using that authorized parent and
validates every child Order/Account identity. QS1-05 enables only the existing Market Reference GET
shape for every enabled QueryPrincipal, including Operations and no-grant D. Other management
routes and unapproved methods deny by default. Direct HTTP follows the same policy; no anonymous
compatibility mode exists. This Local Lab policy does not approve external publication.

Every HTTP-serving process requires a complete validated startup policy under
simplematch.query-service.security; it never generates credentials or reloads policy dynamically.
The selected Local Jupiter test provisions disposable private policy credentials;
Supply approved verifier
properties through Spring Environment, never through public source or logs.
See [runtime configuration](../../../docs/reference/runtime-configuration.md)
and the source-owned Query security and Kubernetes policy tests below.
Current HTTP/PostgreSQL account-read and focused deployed lifecycle verification
do not replace complete Local `verifyAll` or external transport certification.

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
[`QueryHttpSecurityIntegrationTest`](../../query-service/src/test/java/com/simplematch/queryservice/security/QueryHttpSecurityIntegrationTest.java),
[`QueryAccountSummaryHttpTest`](../../query-service/src/test/java/com/simplematch/queryservice/security/QueryAccountSummaryHttpTest.java),
[`QueryOrderHttpTest`](../../query-service/src/test/java/com/simplematch/queryservice/security/QueryOrderHttpTest.java),
[`QueryExecutionsHttpTest`](../../query-service/src/test/java/com/simplematch/queryservice/security/QueryExecutionsHttpTest.java),
[`QueryMarketHttpTest`](../../query-service/src/test/java/com/simplematch/queryservice/security/QueryMarketHttpTest.java),
[`QueryDirectHttpTest`](../../query-service/src/test/java/com/simplematch/queryservice/security/QueryDirectHttpTest.java),
and their snapshot/startup/negative-policy tests. These verify authorization
before selection, policy immutability and credential rejection, unknown
methods, operator separation, mixed-owner results, snapshot interleavings,
database failures. The independently selected
[Kubernetes policy-replacement owner](../../../tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/KubernetesQueryPolicyReplacement.java)
verifies normal stop, effective policy transitions, retired credentials and
Account-source catch-up.
Test existence is not a new execution result or aggregate `verifyAll` PASS.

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
requires canonical topic/partition and dense offsets beginning at zero.
The Matching listener stops on invalid authority or failed processing without acknowledging the
failed offset; uncertain ACK after PostgreSQL commit also stops delivery. Account lifecycle keeps
its existing gap policy. Operators reset reconstructible state with
`QueryProjectionRebuildService.resetForReplay()`, retaining the Matching topic pin and resetting
its local offsets for replay from zero. Same-name Kafka topic replacement is not a replay.

The mounted market-reference artifact is checksum- and trading-day-verified through the shared
artifact contract before `QueryProjectionRebuildService.installMarketReference` replaces the active
day. Production opts into that install after migrations; local and test profiles keep it explicit.

## 現況與尚未完成的 accepted ADR 義務

**CURRENT — source boundary:** Query 提供已授權 PostgreSQL read API，
擁有獨立 inbox/checkpoint 與 rebuildable projection。Local overlay 為
單一 `Recreate` Pod、Redis Cache 已退役；舊雙副本/Redis outage PASS
是 **HISTORICAL**，不是現行 Local 整體認證。Query 不得成為
Risk admission 或 Matching 的同步前置依賴。

**CURRENT — isolated Runtime verification:** fresh `query_service` Flyway V1/V2
與 `db/authorization/query-service/afterMigrate.sql` 由專屬 migrator 安裝。現有 JDBC
projection suite 在實際 restricted Runtime 下驗證 Matching、Account、market
reference、replay 與 rollback；rebuild service 以相同權限清除六張 reconstructible
tables，inbox UPDATE、DDL、跨 schema 與 Flyway history access 皆拒絕。
此為 isolated component evidence，不代表 Local deployment 已驗收。

**TARGET — ADR-0018/0019：**將獨立 owner/migrator 與非 owner Runtime 的最小 grants
落實於 Local deployment；完成 Standard 15-owner
profile 清退但不能削弱各 source group 的 offset/inbox/rebuild 契約。
Query security plan 的外部 transport、授權生命週期與
整合驗收仍各自 gated，Local Lab 不自動證明 Production ready。
權威來源：`services/query-service/src/main/`、ADR-0018/0019、
`docs/plans/query-security-cache-implementation.md`。

## Verification and historical topology

The currently selected deployed Query checks belong to
`RestingBuyKubernetesTest` and its source-owned Query HTTP/JDBC tests.
The selected R19 owner requires one Local `Recreate` Query Pod and
scales Query to zero with a bounded native Pod deletion wait and
zero-replica/no-Pod observation before policy replacement. The owner
trusts normal Kubernetes Pod lifecycle in a healthy isolated cluster
without forced deletion or node partitions. Independent CRI/task/PID/Node
identity proof and old HTTP connection/endpoint probes are retired.
Native Secret deletion/creation and rollout are followed by real HTTP
requests against the one-replica Deployment. The effective policy-version
header, changed Account grant, retained grants, disabled principal and all
retired credentials establish the new policy. Secret/Pod UID comparisons,
Secret contents readback, policy digests/annotations and a second rollout
poller are not required.
The full authorization matrix belongs to Query service integration tests;
the deployed check does not independently audit CNI routes or ReplicaSet internals.
Retired bearer credentials must not regain access. While Query is stopped,
synthetic Kafka Account lifecycle records provide separately observed
acknowledgements, partition/offset and EventID;
post-restart inbox/projection/checkpoint catch-up must agree with those
records. Native Job completion replaces redundant ConfigMap bytecode/UID
readback and Job status checks; the durable domain evidence remains.
That synthetic publication is **not** proof of an Account outbox
or Debezium delivery. The approved source and selected run's evidence own
the actual verdict; the previous Python Local Lab's two-namespace result
is **HISTORICAL**, not current acceptance.
For a focused Local deployed check, use
`./gradlew verifyKubernetes -PkubernetesScenario=resting-buy --no-daemon`
only after completing the [deployment preflight](../../../docs/development/development-workflow.md#deployment-tests)
and confirming the selected test's actual source and disposable resource
ownership. A focused run is not a substitute for the
[complete Local gate](../../../docs/verification/local-production-like-certification.md).
The [archived Query S5 evidence](../../../docs/verification/archive/query-service-certification.md)
includes fifteen-partition, two-Query-replica and Redis-outage assertions that
the current five-owner Local `Recreate` Pod topology do
not automatically reproduce. Historic PASS does not certify the present
source or the ADR-0018/0019 target.
