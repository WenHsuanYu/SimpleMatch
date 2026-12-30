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
| Flyway CLI image & Java API | Migrations run via `deploy/docker/Dockerfile.flyway-runner` in Kubernetes and via the Flyway Java API in tests (no Flyway Gradle plugin is applied). |
| [risk-service build](../../services/risk-service/build.gradle.kts)                                                              | Declares the `risk_service` owner schema.                                  |
| [account-service build](../../services/account-service/build.gradle.kts)                                                        | Declares the `account_service` owner schema.                               |
| [trade-ledger build](../../services/trade-ledger/build.gradle.kts)                                                                | Declares the `persistence` owner schema.                                   |
| [trading-query build](../../services/trading-query/build.gradle.kts)                                                            | Declares the `query_service` durable read-model schema.                    |
| [quickfix-gateway build](../../services/quickfix-gateway/build.gradle.kts) | Owns durable FIX and operator audit state in `quickfix_gateway`. |
| [market-data-service build](../../services/market-data-service/build.gradle.kts) | Owns replayable source-backed order book state in `market_data`. |

### Migration SQL

| File                                                                                                                                                                 | Implementation evidence                                                                                              |
|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------|
| [account-service V1](../../services/account-service/src/main/resources/db/migration/account-service/V1__create_account_service_tables.sql) | Creates Account-owned authority, reservations, inbox and outbox for a fresh owner schema. |
| [account-service V2](../../services/account-service/src/main/resources/db/migration/account-service/V2__use_natural_authority_keys.sql) | Replaces unused surrogate IDs with daily limit, position and OrderID reservation primary keys. |
| [account-service V3](../../services/account-service/src/main/resources/db/migration/account-service/V3__retire_execution_inbox.sql) | Retires the redundant execution inbox only when empty at an approved quiesced migration boundary. |
| [account-service V4](../../services/account-service/src/main/resources/db/migration/account-service/V4__widen_matching_partition_range.sql) | Widens the supported matching partition range. |
| [risk-service V1](../../services/risk-service/src/main/resources/db/migration/risk-service/V1__create_risk_service_tables.sql) | Creates Risk-owned durable admission and outbox state for a fresh owner schema. |
| [risk-service V2](../../services/risk-service/src/main/resources/db/migration/risk-service/V2__use_command_admission_key.sql) | Uses the existing CommandID as the admission journal primary key. |
| [risk-service V3](../../services/risk-service/src/main/resources/db/migration/risk-service/V3__allow_supported_matching_partitions.sql) | Widens the supported matching partition range (`0`–`14`). |
| [trade-ledger V1](../../services/trade-ledger/src/main/resources/db/migration/trade-ledger/V1__create_matching_event_projections.sql)                                        | Creates the six active Matching Event relations directly from an empty schema.                                       |
| [trade-ledger V2](../../services/trade-ledger/src/main/resources/db/migration/trade-ledger/V2__widen_matching_partition_range.sql) | Widens the supported matching partition range. |
| [trading-query V1](../../services/trading-query/src/main/resources/db/migration/trading-query/V1__create_query_read_models.sql)                                         | Creates inbox/checkpoints and query-owned order, execution, account, and active-reference models.                    |
| trading-query V2–V5 | Subsequent versioned migrations through `V5__expand_matching_partition_bounds.sql`. |
| [quickfix-gateway V1](../../services/quickfix-gateway/src/main/resources/db/migration/quickfix-gateway/V1__create_current_quickfix_gateway_schema.sql) | Creates durable FIX sessions, MessageStore, final-event delivery, topic identity checkpoints and operator audit state. |
| [quickfix-gateway V2](../../services/quickfix-gateway/src/main/resources/db/migration/quickfix-gateway/V2__persist_fix_command_intents.sql) | Persists durable FIX command intents. |
| [quickfix-gateway V3](../../services/quickfix-gateway/src/main/resources/db/migration/quickfix-gateway/V3__allow_supported_matching_partitions.sql) | Widens the supported matching partition range. |
| [market-data-service V1](../../services/market-data-service/src/main/resources/db/migration/market-data-service/V1__create_market_data.sql) | Creates Market Data source inbox, partition progress, generation and book projection tables. |
| [market-data-service V2](../../services/market-data-service/src/main/resources/db/migration/market-data-service/V2__pin_matching_topology.sql) | Pins matching topology metadata. |

Use each owner's ordered Flyway migrations for current columns, constraints and grants.
Preserve applied migration checksums and permanent business identities.

Migrations must either use schema-qualified object names or set an explicit search path. They must
not rely on implicit `public`.

### Runtime, connectors, and verification

| Area                        | Implementation evidence                                                                                                                                                                             |
|-----------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Runtime datasource          | Runtime services use owner schemas and explicit Hikari pool sizing; Account and Trading Query use the shared DataSource adapter, other services construct their own pool. |
| Canonical Account identity  | Account JDBC readers/writers bind and rehydrate `java.util.UUID` values matching the Account-domain `AccountId`.                                                                                   |
| Market-reference authority | The offline `tools/market-reference-builder` emits the approved artifact consumed by Risk and Matching; no runtime owner schema or publication outbox exists.                                  |
| Outbox connector            | CDC JSON and Kubernetes connector configuration use schema-qualified owner outbox tables.                                                                                                           |
| Schema contracts            | Service integration tests validate current migrated schemas, constraints, effective authorization and transaction behavior.                                        |
| Java Verification (Flyway verification) | All registered Flyway services, including Trading Query, migrate into one CI database while retaining independent owner schemas and independent `flyway_schema_history`.                         |

### Target persistence design (not yet implemented)

The independent Runtime work is owned by
[#341](https://github.com/WenHsuanYu/SimpleMatch/issues/341);
existing PostgreSQL provisioning and verification issues retain their scope.

Use Spring Boot and Spring Data JDBC across the six Java runtimes. Use aggregate
persistence for suitable domain models, JdbcClient for explicit queries and
conditional SQL, and JdbcTemplate batchUpdate for batch operations on the
pinned Spring Framework 7.1.1. Share the native DataSource and transaction
manager; do not create repositories or mapping layers solely for uniformity.
Use default HikariCP tuning. Verify resource and acquisition budgets without
changing database limits or acceptance deadlines.
Maintain one Boot-managed application DataSource, pool, default transaction
manager and Spring Data JDBC infrastructure per Java runtime. The Gateway's
local durable intent store has an independent resource lifetime, not an
additional application-wide DataSource system. Under the approved Local
singleton model (#351/#404), Market Data retains its restricted pooled
principal and transaction-level serialization without a dedicated session.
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
configuration namespaces after checking all effective consumers; retain actual topology and security
invariants. Prefer native HTTP client configuration only when it reduces
maintained code without weakening the safety-observation deadlines.

## Current schema contract cleanup

The current schema uses native UUIDs for Account and Trading Query canonical identities,
whole-share quantities and exact TWD amounts. Account requires an explicit venue
and trading day; neither LEGACY venue nor wall-clock fallbacks are part of the contract.
Account-wide monetary aggregates retain a wider exact range than an individual v2
reservation's signed-long units.

Trade Ledger uses `trades`, `order_fills`,
`matching_order_projections` and the Matching Event inbox. Flyway smoke/index checks target these
active tables. Trading Query retains mixed-source text event IDs while its canonical account/order/execution
IDs are native UUIDs.

`./gradlew :tests:architecture:test :services:trading-query:test` also executes `check-service-schema-contracts.sql` against PostgreSQL.
These probes first insert valid rows, reject individual invalid values with specific SQLSTATEs,
and roll back every fixture. They complement service JDBC tests; they do not certify a live deployment.
The Trading Query JDBC contract suite on PostgreSQL exercises the production ON CONFLICT branch
and actual transaction rollback.
Trading Query's ordinary test suite uses the Testcontainers PostgreSQL fixture and
canonical Flyway migrations. The fixture records database ownership before migration or writes.
Migration and reset tests use separate databases inside the owned container. Spring's managed-pool
context supplies its canonical DSN dynamically; HTTP fixtures use their narrower DataSource
wrappers. No Trading Query test switches to H2; concurrent snapshot assertions run in the ordinary suite.
Testcontainers removes the container and its databases at test JVM exit. The Trading Query
module and disposable database authority tests require Docker.

Rejection codes have a
simple ASCII token grammar, absent Account reasons are exact empty strings, and SQL requires
nonempty rejected detail. Application constructors retain nonblank detail validation. RELEASED
semantics and existing NOT NULL columns remain unchanged.

Active-reference facts must satisfy the verified artifact's strict price band and routing bounds.
Trading Query validates canonical Account UUID event identities before claiming its inbox while
retaining Matching SHA-256 text IDs.
Gateway stores a complete serialized FIX SessionID as TEXT and checks configured components against
the existing session-table capacities. Account removes the unused release timestamp while preserving
its created/updated timestamp constraint.

Risk, Account, Trade Ledger, Trading Query, QuickFIX and Market Data each provide a fresh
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
