# Observability

This is the canonical target specification for cross-service observability.

Prometheus, Collector, Grafana and Tempo are diagnostic dependencies only.
Their failure must not alter trading or projection behavior, data integrity,
or business acceptance. Admission uses authoritative runtime and durable state,
not telemetry availability.

## Traces and logs

The target trace follows an order through the gateway, synchronous admission, Kafka, matching, and
downstream consumers. Trace and structured-log attributes must carry the identifiers needed to
reconcile that path, including service, environment, trace identifiers, order identity, command
identity, execution identity, and symbol. FIX-facing logs additionally include session identity and
message sequence information where it is safe to retain.

Operator diagnostics and client-facing error text are different contracts. Internal logs should be
specific enough to identify the failing operation, dependency, reason code/detail, deadline, retry
or breaker state, and relevant correlation identities. External protocol adapters must not copy
those internal details directly into client messages. The authoritative audience and mapping rules
are defined by
[Consistency, Recovery, Identity, and Error Boundaries](consistency-recovery-identity-and-errors.md).

Diagnostic usefulness never overrides secret, credential, privacy, or retention rules. Passwords,
tokens, secret configuration, and prohibited payload data remain excluded even from operator logs.

## Metrics

Minimum metrics cover Kafka consumer lag and producer failures, outbox or WAL backlog and
oldest-event age, matching throughput and latency per shard or symbol, and gRPC success, error,
latency, and breaker state. Gateway recovery monitoring should also make unresolved WAL/sidecar
state and reconciliation failure visible so an unready instance can be diagnosed without blind
retries. Labels should be consistent across services so operators can correlate an incident rather
than join incompatible metric vocabularies.

The shared delivery port exposes stable `simplematch.delivery.events` counters for duplicates,
retries, quarantine, and dead letters, plus `simplematch.delivery.observations` gauges for connector
lag, outbox age, and consumer lag. Component, topic, and partition labels identify the affected
delivery boundary. Services without a registry use the no-op port; they do not change business
delivery semantics when telemetry is unavailable.

Persistence exposes the native Micrometer Prometheus registry at
`/actuator/prometheus`. Query uses the same registry but does not expose the
scrape endpoint by default. The optional Local telemetry deployment must
explicitly expose the Prometheus endpoint and restrict its network reach.
Query's security chain permits only an exact GET of that exposed endpoint;
other management routes and business authorization retain their existing
rules. Metrics are diagnostics, never a replacement for durable source or
admission authority.

Risk owns the `matching.commands` CDC measurement consumed by admission backpressure. Its observer
persists the exact Debezium outbox `id` header before acknowledging Kafka, then refreshes
`risk_service.cdc_delivery_lag` only when the observer group's committed offsets have reached every
current topic head. That offset proof keeps healthy zero-traffic periods fresh without rewriting a
timestamp blindly. Missing Kafka progress leaves the previous row untouched so the admission gate
ages out and fails closed; an unpublished Risk outbox row raises connector lag until its exact event
identity is observed. The exported component is `risk-cdc-delivery`, using
`connector_lag_events`, `outbox_age_millis`, and `observation_updated_at_unix_ms` observations.
An at-least-once redelivery with the same event identity, immutable envelope, topic, and partition
is acknowledged after confirming the durable observation, even when Kafka assigns a new offset.
The observation row retains the first recorded Kafka position; a different envelope, topic, or
partition remains a conflict and is not acknowledged.
The row retains a fingerprint of its first correlated Outbox content. Subsequent deliveries match both the saved fingerprint and the current authoritative Outbox. This detects post-observation mutation, not pre-observation changes. Database Bootstrap provisions the distinct `risk_service_runtime` login; owner-scoped grants apply after fresh Flyway V1.
The Runtime principal must allow SELECT/INSERT but deny UPDATE, DELETE,
TRUNCATE and table ownership for the Risk source Outbox before its first CDC
observation. These privileges do not replace the ADR-0016 first-observation
fingerprint or confer immutability against privileged PostgreSQL owners.
Authenticated negative permission tests are the required verification seam.
The durable lag query counts an Outbox event as observed only when the saved first fingerprint
still matches that Outbox row. A later source mutation therefore remains in the measured backlog
instead of silently clearing admission safety evidence.
Each Risk monitor refresh holds a local PostgreSQL transaction. Its JDBC store locks the durable
metric row before measuring the backlog and updating the same row, preventing a lag snapshot from
one replica from being committed after a newer snapshot from another replica. An older refresh
timestamp is rejected instead of overwriting the latest persisted timestamp. The guard serializes
DB measurement; it does not by itself establish that the earlier Kafka-progress probe was fresh.
The timestamp is the durable refresh time.

The intended deployed Risk CDC verification must use public runtime seams.
It must pause and resume the owned Risk connector, observe durable lag and
exact event identity, inspect readiness, and check
the captured Risk log against the sensitive-log contract.
Risk's dedicated `riskCdcDeliveryListenerContainerFactory` uses a stopping Kafka error handler:
an uncorrelated or conflicting record must stop the observer instead of being retried and then
skipped by the default handler. The last safe group offset must not advance past the failed
record; an operator can diagnose and recover without silently treating it as delivered.

Kubernetes Java workloads use Spring Boot's ECS console format. `spring.application.name` supplies
the service identity and `simplematch.environment` supplies the ECS service environment. Runtime
events add safe structured operation/outcome fields; command or correlation identities may be
added when required, but Secrets, full account payloads, and raw FIX payloads remain prohibited.

## Dashboards and alerts

Dashboards make the ordered execution path, outbox health, matching progress, synchronous dependency
health, and recovery readiness visible together. Alerts should detect growing consumer lag, aging
unpublished events, unresolved recovery state, loss of matching progress, dependency error spikes,
and unhealthy or unready workloads. Thresholds are environment-specific operational configuration,
not fixed in this target specification.
