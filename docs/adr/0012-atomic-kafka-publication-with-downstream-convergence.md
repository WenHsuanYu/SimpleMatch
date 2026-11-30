# Require atomic Kafka Matching publication and downstream convergence

Status: accepted design requirement; **not a statement of implemented or certified Kafka transactions**.

## Context

One Matching command may produce many business events that are consumed independently by Query, Account, Persistence, Market Data, and the FIX gateway. Requiring all external sinks to expose an entire command simultaneously would add distributed commit or visibility coordination, and FIX effects cannot simply be rolled back with a database transaction. The scope of a Kafka transaction ends at Kafka; it does not atomically commit those independent sinks.

## Decision

Require the entire output set of a Matching command and its source next-offset to be atomically published **within Kafka**. Require every downstream service to persist its own idempotent effects and replay progress and to converge on the same deterministic authoritative history. Temporary cross-service visibility differences are acceptable; permanent missing events, divergent payloads, duplicate business effects, or unrecoverable progress are not. The downstream contract does **not** require simultaneous whole-command visibility across all five services.

## Consequences

The contract does not weaken the separate strict P0 owner-authority requirement, currently blocked, or activate Kafka transactions in production. P4 Consumer Compatibility remains necessary even if authoritative Kafka atomic publication is proven. An additional application-level Command Completion Protocol is a distinct **candidate**, not an accepted implementation requirement; it needs a demonstrated unmet correctness requirement before adoption. Preserve existing two-SPSC-ring Matching and its current at-least-once implementation until the alternative is proven and approved.
