# ADR-0016: Retain Risk CDC first-observation evidence

Status: Accepted (Risk CDC observation; Local verification only)

## Context

Risk records one durable `cdc_delivery_observation` per Outbox EventID before it
acknowledges the consumed Kafka record. Kafka can assign a new offset when a
Debezium event is published again; the event identity and immutable Outbox
envelope must remain unchanged. The first observation previously retained only
the Kafka position. A later SQL UPDATE to the referenced Outbox row could make
a changed envelope appear to match and incorrectly return `ALREADY_RECORDED`.

The current Risk runtime and Flyway setup use the same database credentials in
Local, and existing test fixtures delete Outbox rows between cases. A privilege
`REVOKE` alone cannot guarantee append-only writes when the runtime role owns
its tables. Blocking all UPDATE/DELETE/TRUNCATE operations with triggers would
require a separate operational and test-cleanup migration.

## Considered alternatives

| Concern | A: runtime append-only Outbox | B: durable first-observation fingerprint |
| --- | --- | --- |
| Integrity | Rejects normal UPDATE/DELETE before or after publication; privileged schema owners remain an exception | Detects changes **after** the first stored observation; cannot prove the pre-observation source history |
| Privileges | Needs separate runtime/Flyway ownership or controlled triggers; the shared Local superuser defeats a bare REVOKE | Works with the current owner role; observation triggers cannot constrain privileged operators |
| Migration | Versioned role/trigger changes and existing test cleanup must be reconciled | V16 adds the function, 32-byte evidence and post-backfill immutability; historical backfill has trust limits |
| Debezium | Consistent with insert-only EventRouter; new DML controls must preserve logical publication | Does not alter the Risk source publication; duplicate classification uses the first saved fingerprint |
| Query cost | No new per-record hashing on lag refresh | Backlog refresh hashes observed Outbox rows, so CPU cost grows with retained payloads; large-scale load evidence remains open |
| Storage cost | Role/trigger metadata, no per-observation digest | 32-byte digest plus PostgreSQL row/storage overhead per observed EventID |
| Operations | Needs separate credentials and replacement for valid test-owned DELETE/maintenance paths | No source-role migration; a source mismatch requires operator diagnosis instead of silent recomputation |
| Recovery | Invalid source mutation fails immediately | Replayed event can use a new offset when content matches; changed source fails closed and requires reconciliation |

Select B for the reproduced post-observation misclassification without
changing the currently shared Local database role or existing append-only
application writer. Candidate A remains Issue #271 and must not be inferred
from B's acceptance.

## Decision

Flyway V16 retains a 32-byte SHA-256 fingerprint of the first correlated Outbox
row on its durable observation. The database computes the fingerprint over
length-framed UTF-8 and binary representations of the original row identity,
route, complete Kafka envelope, aggregate reference and both timestamps. New
observations insert this fingerprint once. Repeated deliveries must match the
stored fingerprint, the current authoritative Outbox envelope, and the first
observed Kafka topic/partition. The physical Kafka offset may differ. Failed
correlation does not acknowledge Kafka or mark the Outbox event as delivered.
Ordinary `UPDATE`, `DELETE` and `TRUNCATE` DML on the observation table are
rejected by V16 triggers, installed after migration backfill. A privileged
database operator can still alter schema or disable triggers.
The lag query uses the first observed topic for already observed EventIDs and
rechecks the stored fingerprint; a changed source topic or envelope remains
undelivered under its original topic rather than silently clearing backlog.

The fingerprint prevents a *post-observation* source change from redefining a
previously confirmed event. It does **not** make the Outbox table physically
append-only or prevent a mutation before the first observation. Risk's
production Outbox writer remains insert-only. Database-role separation and
append-only DML enforcement require a separately scoped design and migration
(follow-up [#271](https://github.com/WenHsuanYu/SimpleMatch/issues/271)).

## Migration and limits

V16 backfills existing observations using their current referenced Outbox row.
This preserves the ability to replay an unchanged event after upgrade, but it
cannot establish what was first observed before V16. A historical mutation
before migration is not retrospectively provable. Existing Kafka observations
retain their original topic, partition, offset and timestamp; the migration
must not rewrite these. The fingerprint is a content-integrity check, not a
cryptographic authentication mechanism against a privileged database actor.

The accepted contract is Risk-only, not a change to Matching authority, Kafka
transactions, consumer offset semantics, Market Data, or admission decisions.
The observer's actual Kafka commit and failure recovery remain independent
integration verification obligations.
