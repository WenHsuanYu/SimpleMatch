# Database Architecture

This is the target specification for SimpleMatch PostgreSQL topology and schema
boundaries under ADR-0018 and ADR-0019. It does not certify current migrations or deployment.

## Topology

SimpleMatch uses one operational PostgreSQL deployment with a schema owned by each service that
persists business or projection state. This keeps local and operational database management bounded
while retaining service-level data ownership. A service does not gain access to another service's
data merely because both schemas are hosted by the same PostgreSQL deployment.

| Service            | Target schema      | Intended responsibility                                                |
|--------------------|--------------------|------------------------------------------------------------------------|
| `risk-service`     | `risk_service`     | Durable admissions, risk decisions, and outbox records                 |
| `account-service`  | `account_service`  | Limits, positions, and reservations                                    |
| `trade-ledger`     | `persistence`      | Execution, order, and audit projections                                |
| `trading-query`    | `query_service`    | Durable order, execution, Account summary, and active-reference reads |
| Market Data | `market_data` | Committed source-backed order books, inbox, partition checkpoints, generations, and snapshots |
| `matching-engine`  | `matching_engine`  | Reserved name for a PostgreSQL-owned journal or outbox (not created by `bootstrap.sql`) |
| `quickfix-gateway` | `quickfix_gateway` | Durable FIX sessions, MessageStore, final-event delivery state, and operator audit |

Trade Ledger and Trading Query retain the existing `persistence` and `query_service` schemas,
their PostgreSQL principals and Flyway history, and their Kafka groups
(`persistence-matching-events`, `query-service-matching-events`, `query-service-account-lifecycle`).
These are durable identities, independent of the application and migration directory names.
The Gateway operational API and audit reason codes retain the existing `PERSISTENCE` identifier.

The Matching reserved entry does not require active business tables.
QuickFIX already owns PostgreSQL state: its fresh Gateway Flyway V1 creates
durable FIX/session, final-event delivery and operator audit tables.
The migration alone does not establish that ADR-0019's least-privilege
bootstrap or end-to-end Local certification has been completed.
Other services receive a schema only when they have a clear persistent ownership need. A shared
`public` schema is not an integration boundary.

## Ownership and access rules

- One service owns each schema's DDL, data writes, and migration history.
- Runtime credentials and the database search path select the owner's schema explicitly; no service
  relies on an implicit `public` schema.
- A service does not directly write another schema. Cross-service interaction uses gRPC, Kafka
  events, or a rebuildable projection.
- Cross-schema foreign keys and write-path joins are prohibited. They couple service availability
  and schema evolution.
- Read sharing is supplied by explicit APIs or projections with their own freshness and rebuild
  guarantees.

## Schema evolution and publication

Every schema change is a versioned Flyway migration owned by the corresponding service and executed
through the official Flyway Gradle plugin or Flyway API.
The owner keeps its Flyway history in its own schema, may evolve versions independently,
and validates the migration before deployment.

For fresh environments, ADR-0019 requires a separate privileged Database Bootstrap phase.
It provisions cluster roles and empty owner schemas before each service's fresh Flyway V1.
The service migrator has no cluster-role creation authority. After migration, an independent
authorization phase applies scoped grants and creates named critical CDC publications.
Authenticated negative permission tests must pass before Connect or workloads start.
SQL V1 migrations are present for the service owners, but bootstrap,
authorization and cross-service runtime convergence require separate evidence.

When Risk or Account publishes a critical integration event, its outbox is in the same owner schema
and transaction as the business state. A separately authenticated Debezium connector uses a
pre-created named publication. Runtime principals must not own tables or modify past Outbox rows.
Market Data is different: it consumes `matching.events` directly and persists the
committed snapshot without a second Market Data outbox or connector.

## Operational implications

The shared deployment is an operational convenience, not shared application state. Backup, restore,
permissions, connection limits, and disaster recovery must preserve schema ownership and allow an
owner to recover without another service writing its data. Moving to separate database deployments
later is an infrastructure change that preserves these ownership and contract rules.

## Target versus execution state

This page owns the target topology and boundary rules. Migration file references, rollout
sequencing, and completion checklists belong in the
[database implementation guide](../../../docs/development/database-implementation-guide.md).
