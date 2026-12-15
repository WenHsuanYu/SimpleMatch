# ADR-0017: Constrain Local Risk Outbox writes at the PostgreSQL runtime role

Status: Accepted. Database Bootstrap and schema/grant provisioning follow [ADR-0019](0019-postgresql-bootstrap-role-and-schema-ownership.md).

## Context and boundary

ADR-0016's first-observation fingerprint only detects source-envelope mutations
**after** the durable CDC observation. It cannot recover an Outbox payload
rewritten before the first observation. Insert-only Java application behavior alone is not a PostgreSQL write fence.

The intended principal boundary is the **authenticated Risk application SQL
session**, not the schema migrator, Debezium replication operator, or a
PostgreSQL superuser. An administrator with DDL authority can grant more
rights or modify the table. This ADR does not claim protection from that actor.


Use a `risk_service_runtime` PostgreSQL LOGIN with no superuser,
CREATEDB, CREATEROLE, replication, BYPASSRLS or role memberships; it does not
own schema, database or tables and cannot CREATE in `risk_service`. PostgreSQL
`NOINHERIT` alone is insufficient because member roles may still permit
`SET ROLE`, so the runtime authorization boundary rejects all incoming memberships.
`USAGE` on the schema, `SELECT, INSERT` on the Outbox and observation,
`SELECT, INSERT, UPDATE` on the admission journal, and `SELECT, UPDATE` on the
CDC lag row. Diagnostic marker permissions are Local-only and do not extend
Outbox authority. The first-observation fingerprint function remains callable by Runtime.
No Outbox UPDATE, DELETE or TRUNCATE privilege is granted. Runtime cannot
ALTER the table, disable triggers or grant itself more privileges.

For fresh bootstrap, per-owner Flyway, grants and runtime startup, follow [ADR-0019](0019-postgresql-bootstrap-role-and-schema-ownership.md). Never authorize Runtime with owner credentials or expose passwords in process arguments, SQL/audit logs or privileged observer output.

## Verification and limitations

Authenticate the actual restricted `risk_service_runtime` PostgreSQL session.
Require successful pre-observation Outbox INSERT; SQLSTATE 42501 for
UPDATE, DELETE, TRUNCATE CASCADE, ALTER and unauthorized SET ROLE; unchanged
source bytes/fingerprint; valid Journal/Outbox commit and rollback. Preserve
real CDC delivery, durable-before-ACK, committed-next, replay and conflict
stop tests. Component authorization does not certify deployed recovery or
load performance.

Any future DDL adding a new Risk writer table or changing grants requires a
matching authorization review. Tests must check effective PostgreSQL rights
using the real runtime login, not just SQL-string or manifest inspection.
