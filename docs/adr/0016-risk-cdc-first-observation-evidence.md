# ADR-0016: Retain Risk CDC first-observation evidence

Status: Accepted (Risk CDC observation; Local verification only)

## Context

Risk records one durable `cdc_delivery_observation` per Outbox EventID before it
acknowledges the consumed Kafka record. Kafka can assign a new offset when a
Debezium event is published again; the event identity and immutable Outbox content must still agree.
Retain both the immutable first-observation fingerprint and the independent
pre-observation runtime authorization boundary in ADR-0017/0019. Table
ownership and privileged DDL can bypass ordinary DML restrictions. Hashing
observed Outbox rows adds CPU and storage cost; measure load when necessary.

## Decision

The fresh Risk schema retains a 32-byte SHA-256 fingerprint of the first correlated Outbox
row on its durable observation. The database computes the fingerprint over
length-framed UTF-8 and binary representations of the original row identity,
route, complete Kafka envelope, aggregate reference and both timestamps. New
observations insert this fingerprint once. Repeated deliveries must match the
stored fingerprint, the current authoritative Outbox envelope, and the first
observed Kafka topic/partition. The physical Kafka offset may differ. Failed
correlation does not acknowledge Kafka or mark the Outbox event as delivered.
Ordinary `UPDATE`, `DELETE` and `TRUNCATE` DML on the observation table are
rejected by triggers. A privileged database operator can still alter schema or disable triggers.
The lag query uses the same fingerprint match before treating an Outbox EventID
as delivered, so a changed source row does not silently clear backlog.

The fingerprint prevents a *post-observation* source change from redefining a
previously confirmed event. It does **not** make the Outbox table physically
append-only or prevent a mutation before the first observation. Risk's
production Outbox writer remains insert-only. Pre-observation runtime authorization
is governed by [ADR-0017](0017-risk-outbox-runtime-append-only-role.md) and
[ADR-0019](0019-postgresql-bootstrap-role-and-schema-ownership.md).

## Limits

The fingerprint is a content-integrity check, not cryptographic authentication
against a privileged database actor. No historical observation backfill is required.

The accepted contract is Risk-only, not a change to Matching authority, Kafka
transactions, consumer offset semantics, Market Data, or admission decisions.
The observer's actual Kafka commit and failure recovery remain independent
integration verification obligations.

Verify both the fingerprint and the actual authenticated restricted Runtime login; a schema migration alone does not establish deployed identity.
