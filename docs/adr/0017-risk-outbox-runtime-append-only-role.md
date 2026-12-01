# ADR-0017: Constrain Local Risk Outbox writes at the PostgreSQL runtime role

Status: Accepted for #271 Local source and disposable integration verification;
deployment Gate 4/5/6 acceptance is not implied.
Supersession: [ADR-0019](0019-postgresql-bootstrap-role-and-schema-ownership.md)
moves role creation to Database Bootstrap and replaces the V17 migration sequence.
The append-only runtime authorization and first-observation requirement remain applicable.
The V17 details below record the earlier implementation design.

## Context and boundary

ADR-0016's first-observation fingerprint only detects source-envelope mutations
**after** the durable CDC observation. It cannot recover an Outbox payload
rewritten before the first observation. Risk's Java Outbox repository already
inserts only, but its former Local PostgreSQL login was the same privileged
identity as the Flyway migrator and could update an already committed source
row. Merely removing Java UPDATE calls is not a PostgreSQL write fence.

The intended principal boundary is the **authenticated Risk application SQL
session**, not the schema migrator, Debezium replication operator, or a
PostgreSQL superuser. An administrator with DDL authority can grant more
rights or modify the table. This ADR does not claim protection from that actor.

## Options

| Concern | A: separate runtime grants (selected) | B: source Outbox triggers |
| --- | --- | --- |
| First observation | SQL authorization rejects runtime UPDATE, DELETE, TRUNCATE before any Kafka observation | BEFORE UPDATE/DELETE/TRUNCATE triggers reject ordinary DML regardless of current grant |
| Owner bypass | Table owner/superuser can still mutate | Table owner/superuser can disable or drop triggers |
| Historic Flyway V8 | Owner retains necessary UPDATE for `created_at` backfill | Trigger must be installed strictly after V8 or migration is blocked |
| V16 fingerprint | Complementary post-observation detection survives unchanged | Complementary but changes legacy owner-only drift tests |
| Valid cleanup | Existing authorized test-owner cleanup can DELETE Outbox | Owner fixture cleanup must be redesigned or bypass trigger |
| CDC | Debezium remains independently authenticated and publication/slot permissions are unchanged | Source triggers do not affect INSERT/WAL capture, but need extra regression |
| Administration | Requires distinct credential provisioner, ownership audit and role maintenance | No login split, but privileged operators still bypass and triggers need ongoing upgrade/cleanup governance |

Choose **A**: a `risk_service_runtime` PostgreSQL LOGIN with no superuser,
CREATEDB, CREATEROLE, replication, BYPASSRLS or role memberships; it does not
own schema, database or tables and cannot CREATE in `risk_service`. PostgreSQL
`NOINHERIT` alone is insufficient because member roles may still permit
`SET ROLE`, so V17 explicitly rejects all incoming memberships. Runtime has
`USAGE` on the schema, `SELECT, INSERT` on the Outbox and observation,
`SELECT, INSERT, UPDATE` on the admission journal, and `SELECT, UPDATE` on the
CDC lag row. Diagnostic marker permissions are Local-only and do not extend
Outbox authority. The V16 fingerprint function remains callable by Runtime.
No Outbox UPDATE, DELETE or TRUNCATE privilege is granted. Runtime cannot
ALTER the table, disable triggers or grant itself more privileges.

## Historical V17 migration and Local bootstrap sequence (superseded)

The following records the earlier #271 implementation and its transition
configuration; it is **not** the approved installation procedure for new Local
databases. [ADR-0019](0019-postgresql-bootstrap-role-and-schema-ownership.md)
and the [PostgreSQL bootstrap](../../tools/postgresql-bootstrap/README.md) /
[migration](../../tools/postgresql-migration/README.md) contracts govern the
fresh bootstrap → per-owner Flyway V1 → grants/publications → runtime start
target. Retained V17 SQL and older Kubernetes credential-job references
do not establish that final target or its Local verification passed.

Flyway V17 is strictly after V8's committed-Outbox timestamp repair and V16's
observation fingerprint backfill. It creates and validates the nonprivileged
runtime role and grants the minimum existing business-table rights. PostgreSQL
roles are cluster-wide, so V17 requires a **Local privileged Flyway owner**
with permission to create a role and issue the grants. If the migrator lacks
CREATEROLE, migration must fail closed until a separate authorized database
administrator provisions that role; granting extra privilege to Runtime is
not a remedy. No role password is written to Flyway history.

For a fresh disposable Local Kubernetes run, the run owner generates two
different passwords/DSNs: the existing PostgreSQL/Flyway owner and
`risk_service_runtime`. It stores only the latter in the Risk workload's
`risk-service-secrets.postgres_dsn`. The `risk-service-runtime-credentials`
Job runs **after Risk Flyway V17** and **before Risk Deployment**, reading the
secret's `runtime_password` key and executing a narrowly scoped psql
`ALTER ROLE ... PASSWORD` from the Local ConfigMap. The psql client does not
echo the secret to Job output or place it in command-line arguments. The SQL
sent to PostgreSQL contains a password literal: server statement/error logs
or privileged `pg_stat_activity` inspection can reveal it, so operators must
review database SQL/audit logging and privileged observer access before
bootstrap. The Local Kafka Connect Risk connector retains its existing
publication/replication configuration and **shares the privileged bootstrap
PostgreSQL account with Flyway**; Runtime alone is the separate non-owner
principal. Further Connect least-privilege separation requires its own
publication/slot permission migration. Neither Kafka offsets nor PostgreSQL
replication slots are reset.

For a pre-existing Local database, stop or fence existing Risk writers that
still use an owner DSN before the cutover. Run the authorized owner migration,
provision the separate runtime login password, replace the Risk workload DSN,
and establish that the new connection's `session_user`, table privileges and
absence of schema ownership match this ADR before resuming admission. A
successful schema migration alone does **not** revoke the owner credentials
already present in an existing Risk Pod. Retained maintenance and fixture
cleanup must use a separately authorized owner, never the Risk login.

## Verification and limitations

The #271 regression tests authenticate an actual PostgreSQL 18.4 connection
as `risk_service_runtime`, commit a previously unobserved Outbox event, and
require `42501` on UPDATE, DELETE and TRUNCATE CASCADE, with independently
read source bytes unchanged. The tests reject Runtime ALTER TABLE, retain
valid INSERT and Journal/Outbox local commit/rollback, upgrade historical V8
rows, retain a populated V10/V15 Observation and original Kafka position
through V16/V17, and publish a fresh Runtime insert through disposable
Debezium/Kafka. The actual Local psql role password script is run in an owned
PostgreSQL Testcontainer. The production Risk CDC observer fixture also
authenticates its JDBC store as the restricted Runtime role while checking
durable-before-ACK, committed-next, replay and conflict stop. Neither this
role fence nor a local container test certifies
five-owner Kubernetes Gate 4/5/6, process SIGKILL, broker/rebalance recovery,
or retained-Outbox SHA-256 load/EXPLAIN performance.

Any future DDL adding a new Risk writer table or changing grants requires a
matching authorization review. Tests must check effective PostgreSQL rights
using the real runtime login, not just SQL-string or manifest inspection.
