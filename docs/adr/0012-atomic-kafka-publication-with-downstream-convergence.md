# Require atomic Kafka Matching publication and downstream convergence

Status: accepted design requirement.

## Context

One Matching command may produce many business events that are consumed independently by Trading Query, Account, Trade Ledger, Market Data, and the FIX gateway. Requiring all external sinks to expose an entire command simultaneously would add distributed commit or visibility coordination, and FIX effects cannot simply be rolled back with a database transaction. The scope of a Kafka transaction ends at Kafka; it does not atomically commit those independent sinks.

## Decision

Require the entire output set of a Matching command and its source next-offset to be atomically published **within Kafka**. Require every downstream service to persist its own idempotent effects and replay progress and to converge on the same deterministic authoritative history. Temporary cross-service visibility differences are acceptable; permanent missing events, divergent payloads, duplicate business effects, or unrecoverable progress are not. The downstream contract does **not** require simultaneous whole-command visibility across all five services.

## Consequences

Kafka atomic publication does not itself certify stronger cross-owner Broker fencing or independent downstream effects. Consumer compatibility, deterministic replay, dual SPSC rings and the Local recovery requirements in the [Matching specification](../plans/matching-local-safety-and-verification.md) remain binding. An application-level Command Completion Protocol is a candidate only, requiring a demonstrated correctness gap and separate approval.
