# Database Implementation Guide

The canonical target database topology and ownership rules are in
[the target platform specification](../../services/docs/platform/database-architecture.md). Cross-
service identity, recovery, and retry semantics are in
[Consistency, Recovery, Identity, and Error Boundaries](../../services/docs/platform/consistency-recovery-identity-and-errors.md).
This guide maps the current repository migrations and verification owners; it
is not a second target-architecture source. ADR-0019 requires cluster-role
Database Bootstrap, fresh owner-scoped Flyway V1, scoped grants and named
publications, and authenticated negative tests before Connect and workloads.
The presence of SQL files does not certify the complete Local topology.

## Implementation touchpoints

### Flyway convention and build configuration

| File                                                                                                                         | Implementation responsibility                                              |
|------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------|
| Native Flyway Gradle plugin in each owner build | Declares the owner schema and uses native Flyway tasks and credentials. |
| [risk-service build](../../services/risk-service/build.gradle.kts)                                                              | Declares the `risk_service` owner schema.                                  |
| [account-service build](../../services/account-service/build.gradle.kts)                                                        | Declares the `account_service` owner schema.                               |
| [persistence build](../../services/persistence/build.gradle.kts)                                                                | Declares the `persistence` owner schema.                                   |
| [query-service build](../../services/query-service/build.gradle.kts)                                                            | Declares the `query_service` rebuildable read-model schema.                |
| [quickfix-gateway build](../../services/quickfix-gateway/build.gradle.kts) | Owns durable FIX and operator audit state in `quickfix_gateway`. |
| [unified-market-data build](../../services/unified-market-data/build.gradle.kts) | Owns replayable source-backed order book state in `unified_market_data`. |

### Migration SQL

| File                                                                                                                                                                 | Implementation evidence                                                                                              |
|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------|
| [account-service V1](../../services/account-service/src/main/resources/db/migration/account-service/V1__create_account_service_tables.sql) | Creates Account-owned authority, reservations, inbox and outbox for a fresh owner schema. |
| [risk-service V1](../../services/risk-service/src/main/resources/db/migration/risk-service/V1__create_risk_service_tables.sql) | Creates Risk-owned durable admission and outbox state for a fresh owner schema. |
| [persistence V1](../../services/persistence/src/main/resources/db/migration/persistence/V1__create_matching_event_projections.sql)                                        | Creates the six active Matching Event relations directly from an empty schema.                                       |
| [query-service V1](../../services/query-service/src/main/resources/db/migration/query-service/V1__create_query_read_models.sql)                                         | Creates inbox/checkpoints and query-owned order, execution, account, and active-reference models.                    |
| [quickfix-gateway V1](../../services/quickfix-gateway/src/main/resources/db/migration/quickfix-gateway/V1__create_current_quickfix_gateway_schema.sql) | Creates durable FIX sessions, MessageStore, final-event delivery, topic identity checkpoints and operator audit state. |
| [unified-market-data V1](../../services/unified-market-data/src/main/resources/db/migration/unified-market-data/V1__create_unified_market_data.sql) | Creates Unified source inbox, partition progress, generation and book projection tables. |

Use each owner's sole V1 SQL for fresh-install columns, constraints and grants; historical
versioned migration records are not executable files in the current owner paths.

Migrations must either use schema-qualified object names or set an explicit search path. They must
not rely on implicit `public`.

### Runtime, connectors, and verification

| Area                        | Implementation evidence                                                                                                                                                                             |
|-----------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Runtime datasource          | Runtime services use owner schemas and explicit Hikari pool sizing; Account and Query use the shared DataSource adapter, other services construct their own pool. |
| Canonical Account identity  | Account JDBC readers/writers bind and rehydrate `java.util.UUID` values matching the Account-domain `AccountId`.                                                                                   |
| Market-reference authority | The offline `tools/market-reference-builder` emits the approved artifact consumed by Risk and Matching; no runtime owner schema or publication outbox exists.                                  |
| Outbox connector            | Compose/Kubernetes connector configuration uses schema-qualified owner outbox tables.                                                                                                               |
| Migration tests             | Service integration tests validate fresh V1 schemas, constraints, effective authorization and transaction behavior.                                                                |
| Java Verification (Flyway verification) | All registered Flyway services, including Query Service, migrate into one CI database while retaining independent owner schemas and independent `flyway_schema_history`.                         |

### Target persistence design (not yet implemented)

The independent Runtime work is owned by
[#341](https://github.com/WenHsuanYu/SimpleMatch/issues/341);
existing PostgreSQL provisioning and verification issues retain their scope.

Use Spring Boot and Spring Data JDBC across the six Java runtimes. Use aggregate
persistence for suitable domain models, JdbcClient for explicit queries and
conditional SQL, and JdbcTemplate batchUpdate for batch operations on the
pinned Spring Framework 7.0.8. Share the native DataSource and transaction
manager; do not create repositories or mapping layers solely for uniformity.
Use default HikariCP tuning. Verify resource and acquisition budgets without
changing database limits or acceptance deadlines.
Maintain one Boot-managed application DataSource, pool, default transaction
manager and Spring Data JDBC infrastructure per Java runtime. The Gateway's
local durable intent store and UMD's physical ownership connection do not
justify exceptions to this configuration policy. They are independent
resource lifetimes, not additional application-wide DataSource systems.
For the Gateway, prefer a single local store component owning its native
embedded JDBC resource, using the existing Spring JDBC primitives or direct
JDBC for a smaller local transaction. Do not publish a second default
DataSource or transaction manager, introduce another pool, repository scan,
routing DataSource, dialect or custom configuration framework. A local
transaction must use only its own connection; never enlist it in a
PostgreSQL transaction. If H2 is selected, explicitly disable unintended
embedded auto-configuration of the primary PostgreSQL DataSource.
Do not silently change transaction deadlines, runtime/migrator privileges,
or the acceptance resource budget.

Use Boot's DataSource auto-configuration and standard spring.datasource
properties. Retire custom DataSource construction, PostgreSQL URI normalization
and the competing DSN namespace, including their configuration producers,
consumers and exclusive tests. Use native JDBC URL and credential properties,
owner schema and TLS settings, and Kubernetes Secret references. Retire custom
Secret-provenance and property-precedence policies; retain database privileges,
credential isolation and verified TLS where required. Do not maintain a
compatibility DSN or a replacement provenance validator. Keep Flyway's
independent owner connection and remove its obsolete runtime DSN fallback.
Preserve independent runtime/migrator roles and actual transaction, security
and recovery contracts. Verify with the smallest decisive native/public seams;
existing custom verification tools have no automatic retention claim.
Retire transition-only and redundant tests and their exclusive tooling.
Keep current implementation documentation synchronized at each completed
change; do not accumulate obsolete descriptions as a change log.

Prefer Boot-managed Jackson 3 for project-owned JSON mapping, preserving
canonical artifact and CDC payload bytes, fingerprints and strict semantic
validation. Do not force removal of Jackson 2 required by third-party
dependencies or introduce a shared serialization framework. Retire unused
configuration namespaces, including MarketProperties and ObservabilityProperties,
after checking all effective consumers; retain actual topology and security
invariants. Prefer native HTTP client configuration only when it reduces
maintained code without weakening the safety-observation deadlines.

## Current schema contract cleanup

The current schema uses native UUIDs for Account and Query canonical identities,
whole-share quantities and exact TWD amounts. Account requires an explicit venue
and trading day; neither LEGACY venue nor wall-clock fallbacks are part of the contract.
Account-wide monetary aggregates retain a wider exact range than an individual v2
reservation's signed-long units.

Persistence uses `trades`, `order_fills`,
`matching_order_projections` and the Matching Event inbox. Flyway smoke/index checks target these
active tables. Query retains mixed-source text event IDs while its canonical account/order/execution
IDs are native UUIDs.

`./gradlew :tools:dependency-tests:test :services:query-service:test` also executes `check-service-schema-contracts.sql` against PostgreSQL.
These probes first insert valid rows, reject individual invalid values with specific SQLSTATEs,
and roll back every fixture. They complement service JDBC tests; they do not certify a live deployment.
The Query JDBC contract suite on PostgreSQL exercises the production ON CONFLICT branch
and actual transaction rollback.
Query's ordinary test suite uses the Testcontainers PostgreSQL fixture and
canonical Flyway migrations. The fixture records database ownership before migration or writes.
Migration and reset tests use separate databases inside the owned container. Spring's managed-pool
context supplies its canonical DSN dynamically; HTTP fixtures use their narrower DataSource
wrappers. No Query test switches to H2; concurrent snapshot assertions run in the ordinary suite.
Testcontainers removes the container and its databases at test JVM exit. The Query
module and disposable database authority tests require Docker.

Rejection codes have a
simple ASCII token grammar, absent Account reasons are exact empty strings, and SQL requires
nonempty rejected detail. Application constructors retain nonblank detail validation. RELEASED
semantics and existing NOT NULL columns remain unchanged.

Active-reference facts must satisfy the verified artifact's strict price band and routing bounds.
Query validates canonical Account UUID event identities before claiming its inbox while
retaining Matching SHA-256 text IDs.
Gateway stores a complete serialized FIX SessionID as TEXT and checks configured components against
the existing session-table capacities. Account removes the unused release timestamp while preserving
its created/updated timestamp constraint.

Risk, Account, Persistence, Query, QuickFIX and Unified each provide a fresh
owner V1 migration. These files apply to fresh run-owned schemas only; existing
databases are not automatically repaired or reset. Full bootstrap, grants,
publication readiness, and deployment certification remain separately gated.

## Identity and persistence rule

Database convenience does not define identity ownership. A canonical identifier is defined by its
owning domain and then persisted using a compatible native database representation. Account Service
owns canonical `account_id`; Gateway and Risk only validate or propagate that UUID. Shared database
hosting does not give another service permission to invent, rewrite, or join against Account-owned
identity state.

## Rollout checklist

- Confirm the service schema is declared through the native Flyway plugin.
- Apply versioned migrations through the owning service task.
- Verify runtime datasource selection and connector table inclusion are schema-qualified.
- When an identity representation changes, verify the owning domain type, service boundary, JDBC
  bindings, constraints, and clean-install migration together.
- Run the owning service's migration and integration checks before deployment.
- Keep implementation status, command output, and phase evidence in repository execution material
  rather than the target-specification tree.
