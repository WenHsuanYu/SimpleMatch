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
| [SimpleMatchFlywayServicePlugin.kt](../../build-logic/src/main/kotlin/com/simplematch/gradle/SimpleMatchFlywayServicePlugin.kt) | Resolves service-scoped schema configuration and Flyway history placement. |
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
| [quickfix-gateway V1](../../services/quickfix-gateway/src/main/resources/db/migration/quickfix-gateway/V1__create_current_quickfix_gateway_schema.sql) | Creates durable FIX sessions, MessageStore, final-event delivery and operator audit state. |
| [quickfix-gateway V2](../../services/quickfix-gateway/src/main/resources/db/migration/quickfix-gateway/V2__pin_matching_event_source.sql) | Pins Kafka topic identity and exact final-event checkpoint; unpinned history requires explicit recovery. |
| [unified-market-data V1](../../services/unified-market-data/src/main/resources/db/migration/unified-market-data/V1__create_unified_market_data.sql) | Creates Unified source inbox, partition progress, generation and book projection tables. |

Use current V1 SQL for fresh-install column and constraint authority; historical
versioned migration records are not executable files in the current owner paths.

Migrations must either use schema-qualified object names or set an explicit search path. They must
not rely on implicit `public`.

### Runtime, connectors, and verification

| Area                        | Implementation evidence                                                                                                                                                                             |
|-----------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Runtime datasource          | Risk and Account persistence select their owner schemas rather than `public`; Query uses the shared Boot adapter with `query_service` pool policy.                                                   |
| Canonical Account identity  | Account JDBC readers/writers bind and rehydrate `java.util.UUID` values matching the Account-domain `AccountId`.                                                                                   |
| Market-reference authority | The offline `tools/market-reference-builder` emits the approved artifact consumed by Risk and Matching; no runtime owner schema or publication outbox exists.                                  |
| Outbox connector            | Compose/Kubernetes connector configuration uses schema-qualified owner outbox tables.                                                                                                               |
| Migration tests             | Service migration tests validate owner schemas, versioned migrations, constraints, and clean-install/idempotent migration behavior.                                                                |
| Flyway CI                   | All registered Flyway services, including Query Service, migrate into one CI database while retaining independent owner schemas and independent `flyway_schema_history`.                         |

## Current schema contract cleanup

The [completed schema cleanup record](../verification/archive/schema-contract-cleanup-record.md) records the no-legacy-data
assumption, service ownership, current symbol/venue rule and validation boundaries. The current
schema uses native UUIDs for Account and Query canonical identities, whole-share quantities and exact TWD
amounts. Account requires an explicit venue and trading day; neither LEGACY venue nor wall-clock
fallbacks are part of the active contract. Account-wide monetary aggregates retain a wider exact
range than an individual v2 reservation's signed-long units.

Persistence uses `trades`, `order_fills`,
`matching_order_projections` and the Matching Event inbox. Flyway smoke/index checks target these
active tables. Query retains mixed-source text event IDs while its canonical account/order/execution
IDs are native UUIDs. The legacy Market Data Projection implementation accepts
the shared instrument contract's 12-character symbol capacity but is not the
current Local Unified Market Data owner and requires separate retirement.

`./gradlew verifyPostgres` also executes `check-service-schema-contracts.sql` against PostgreSQL.
These probes first insert valid rows, reject individual invalid values with specific SQLSTATEs,
and roll back every fixture. They complement service JDBC tests; they do not certify a live deployment.
The [completed follow-up record](../verification/archive/schema-contract-followup-record.md) documents the existing Query JDBC
contract suite on PostgreSQL, exercising the production ON CONFLICT branch and actual transaction
rollback.
Query's ordinary and focused JDBC tasks use the same Testcontainers PostgreSQL fixture and
canonical Flyway migrations. The fixture records database ownership before migration or writes.
Migration and reset tests use separate databases inside the owned container. Spring's managed-pool
context supplies its canonical DSN dynamically; HTTP fixtures use their narrower DataSource
wrappers. No Query test switches to H2, and concurrent snapshot assertions run in both tasks.
Testcontainers removes the container and its databases at test JVM exit. Both the ordinary
Query task and the focused `postgresJdbcTest` alias require Docker. The former Python/`psql`
collector contract was retired in Issue #202 and is not executed by this focused task;
other `verifyPostgres` owners may have separate `psql` prerequisites.

Rejection codes have a
simple ASCII token grammar, absent Account reasons are exact empty strings, and SQL requires
nonempty rejected detail. Application constructors retain nonblank detail validation. RELEASED
semantics and existing NOT NULL columns remain unchanged.

The [completed hardening record](../verification/archive/schema-contract-hardening-record.md) documents complete
active-reference facts with the verified artifact's strict price band and routing bounds. Query validates
canonical Account UUID event identities before claiming its inbox while retaining Matching SHA-256 text IDs.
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

- Confirm the service schema is declared through the shared Flyway convention.
- Apply versioned migrations through the owning service task.
- Verify runtime datasource selection and connector table inclusion are schema-qualified.
- When an identity representation changes, verify the owning domain type, service boundary, JDBC
  bindings, constraints, and clean-install migration together.
- Run the owning service's migration and integration checks before deployment.
- Keep implementation status, command output, and phase evidence in repository execution material
  rather than the target-specification tree.
