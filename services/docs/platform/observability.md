# Observability

This is the canonical target specification for cross-service observability.

Prometheus, Collector, Grafana and Tempo are diagnostic dependencies only.
Their failure must not alter trading or projection behavior, data integrity,
or business acceptance. Admission uses authoritative runtime and durable state,
not telemetry availability.

## Integration and remaining qualification

The expanded runtime scope in #341 reuses the completed
#319/#322/#323/#325 observability and shared acceptance evidence.
The later #388/#395 reduction retires custom positive qualification tools.

The [December 8 Solution B design](../../../docs/plans/archive/gateway-progress-aware-admission-spec.md)
records the earlier Local stack selection. The native instrumentation direction
below supersedes its JSON metrics adapter, which is now retired.

The final complete Local backend has one standard deployment topology,
including Prometheus, OpenTelemetry Collector, Tempo and Grafana. Do not
maintain separate business-only, metrics-only or tracing deployment variants
or a telemetry enablement switch. Standard deployment inclusion does not
make diagnostics a business startup, readiness, admission or recovery
dependency. Focused component fixtures are not alternative backend deployments.
Verify diagnostic functionality separately from business correctness, using
one shared deployed outage witness rather than a second backend topology.

Use native Grafana/PromQL/TraceQL for positive diagnostic evidence from the
normal workload, Matching recovery, Trading Query and Market Data operations
where qualification of changed diagnostic contracts is required. The existing
complete backend scenario retains the independent outage witness. Stop the run-owned diagnostic
deployments once, while trading is still open, and prove a real FIX IOC's
durable business outcome and unchanged admission audit. Preserve the final
outage observation and existing close, replay and cleanup assertions.
Report diagnostic qualification independently of business correctness and
outage isolation. The completed #322/#323/#325 and #319 evidence remains
historical; do not reopen those issues or recreate retired qualification tools.
A failed diagnostic query must not prevent otherwise executable business
assertions. Missing required evidence for a changed diagnostic contract
blocks that qualification, not the independent business verdict.
Do not duplicate the workload or create a separate certification campaign.

Keep Micrometer for Java metrics and the existing diagnostic stack. Retain ECS
structured stdout and the authoritative PostgreSQL Gateway operation audit;
additional log aggregation is not required for this Local scope. Use one
run-owned diagnostic configuration, short retention, bounded CPU, memory and
storage, namespace-scoped scrape and OTLP access, and local port-forward
for Grafana. Keep metric labels bounded to service, component, fixed
partition or other low-cardinality values, never unique business or
trace identities. Diagnostics must not grant admission or replay authority
or modify CDC, Matching fencing or atomic Kafka publication guarantees.

Cover all seven Local business runtimes and minimal infrastructure diagnostics
with maintained native instrumentation and the existing stack. Trading Query
metrics and tracing and standalone Market Data diagnostics have source and
overlay wiring. The completed #319 and #388 evidence qualifies their recorded
source and runs, not every subsequent integrated deployment.
Matching initial recovery has native OTLP/HTTP trace wiring and
Matching has a native OTLP/HTTP metrics module sourced from the same typed
owner observation as safety JSON. The standard Local deployment routes
Native metrics through the pinned Collector's Prometheus exporter. Component
qualification used actual SDK export, Collector and Prometheus with five
synthetic partition observations. Deployed workload, trace and failure
isolation evidence is recorded in #319/#325 and #388/#395. Use
native Spring instrumentation for all six Java runtimes, including Market
Data's Spring Boot runtime. Keep Java metrics on the existing
Micrometer Prometheus scrape path; do not migrate Java metrics to OTLP merely
to standardize transport. Send traces from all seven runtimes through the
existing OpenTelemetry Collector to Tempo.
Use maintained native instrumentation rather than custom JSON parsing and
exposition. Native Matching OTLP metrics use the Collector's Prometheus exporter
with a 30-second series expiration. The custom exporter and its exclusive tests
are removed. Measure runtime performance and diagnostic failure isolation in
the shared deployed acceptance scenario.
Use one collection path per metric family. Prometheus and Grafana remain the
common metrics storage and query surfaces, regardless of source transport.

Apply [ADR-0007](../../../docs/adr/0007-retire-pre-release-compatibility.md).
There is no historical telemetry compatibility or data migration requirement.
Qualify the necessary diagnostic meanings and failure isolation of the final
implementation, not exact parity with obsolete metric names, labels, endpoints
or dashboards. Update active queries and configuration together. No dual
collection, compatibility alias or migration harness is retained.

Select Native Matching metrics by independent diagnostic value, not the old
exporter's gauge inventory. Cover owner runtime, partition, ownership and
recovery status; source observation freshness; input/output ring utilization
and capacity; pending inputs and publications; publication capacity; and
local processing progress. Use the highest contiguous completed offset as the
local progress watermark, not the transient next-commit candidate that
disappears after acknowledgement. Neither is the broker-committed offset.
The metric reports -1 for an unknown completion watermark instead of
refreshing a retained prior value. Replace the old adapter-specific source-up gauge with native
collection availability, per-owner series presence and source freshness;
Collector reachability alone does not establish owner health. Retain ring
high-water marks or additional progress offsets only if they provide
independent diagnostic value; sampled occupancy cannot prove between-sample
peaks. Do not impose a fixed metric count or permanent metric-by-metric
migration tests. This minimization applies only to diagnostic telemetry,
not authoritative observation fields or safety validation.

Native metrics use the pinned OpenTelemetry SDK's observable gauges and
periodic reader. A contended diagnostic snapshot may be dropped rather than
stall the owner. Independent callbacks may observe different captures.
Flag-only unready reports invalidate readiness without refreshing the last
complete source timestamp; a fresh complete terminal capture retains its
own capture timestamp. The SDK and Collector may retain last
values; correlate them with readiness, source freshness and series expiry,
not the Prometheus scrape timestamp. Partition-open also represents recovery
completion in the current replay model; do not duplicate that metric.

Minimize infrastructure diagnostics by using existing service metrics and
supported native management interfaces first: Kafka broker/client metrics
and JMX, Connect REST status, Debezium JMX and Risk CDC observations,
PostgreSQL statistics views, Redis INFO, and the Kubernetes API and kubectl.
On-demand inspection is sufficient unless a concrete diagnostic need
requires continuous time series or cross-service correlation not provided
by existing metrics. In that case use a maintained native receiver or
exporter with bounded resources and least privilege. Do not require an
exporter, dashboard or alert set for every infrastructure component, create
custom infrastructure exporters, or retest infrastructure internals.
Preserve independent SimpleMatch CDC, atomic publication, persistence,
ownership and recovery verification.

Keep Gateway's safety observation contract separate from diagnostic export.
The current Matching publisher moves routine observation serialization and
file I/O off the owner loop using a bounded latest-value handoff. Preserve
that mechanism or simplify it only with equivalent safety and failure proof.
Capture coherent typed facts on their owning thread and publish bounded,
immutable snapshots for readers; do not read mutable replay state concurrently
without synchronization. Preserve observation source timestamps, terminal
invalidation, ownership/capacity identity, freshness and fail-closed behavior.
SDK callbacks may consume only safely published facts. Diagnostic telemetry
outage or diagnostic write failure must not cause business failure; failure
of the authoritative safety observation still fails closed independently. Keep essential
status/baseline and ownership semantics intact; no new general telemetry
framework or custom wire parser. Retain the existing direct JSON safety
observation transport and use existing JSON libraries for typed mapping,
retaining necessary semantic validation. Do not introduce a new RPC or wire
schema solely for this refactor. Exact native export and handoff choices
remain subject to verification. Use the owning issues and the L0-L3 Spec
acceptance policy; reuse compatible deployed business and failure evidence.
Do not create a separate full observability certification.
Remove unused configuration, adapters and redundant verification rather than
introducing replacements or hypothetical capabilities. Distinguish diagnostic
data from durable business and admission authority. Preserve least privilege,
bounded resources and independent business non-effect and recovery oracles;
do not require retention of existing custom verifiers. This target is not a
deployment or runtime acceptance result.

## Traces and logs

The target trace follows an order through the gateway, synchronous admission, Kafka, matching, and
downstream consumers. Trace and structured-log attributes must carry the identifiers needed to
reconcile that path, including service, environment, trace identifiers, order identity, command
identity, execution identity, and symbol. FIX-facing logs additionally include session identity and
message sequence information where it is safe to retain.

Operator diagnostics and client-facing error text are different contracts. Internal logs should be
specific enough to identify the failing operation, dependency, reason code/detail, deadline, retry
or overload outcome, and relevant correlation identities. External protocol adapters must not copy
those internal details directly into client messages. The authoritative audience and mapping rules
are defined by
[Consistency, Recovery, Identity, and Error Boundaries](consistency-recovery-identity-and-errors.md).

Diagnostic usefulness never overrides secret, credential, privacy, or retention rules. Passwords,
tokens, secret configuration, and prohibited payload data remain excluded even from operator logs.

## Metrics

Minimum metrics cover Kafka consumer lag and producer failures, outbox or durable intent backlog and
oldest-event age, matching throughput and latency per shard or symbol, and gRPC success, error,
latency, and overload outcomes. Gateway recovery monitoring should also make unresolved intent and outcome
state and reconciliation failure visible so an unready instance can be diagnosed without blind
retries. Labels should be consistent across services so operators can correlate an incident rather
than join incompatible metric vocabularies.

The shared delivery port exposes stable `simplematch.delivery.events` counters for duplicates,
retries and quarantine, plus `simplematch.delivery.observations` gauges for connector
lag, outbox age, and consumer lag. Component, topic, and partition labels identify the affected
delivery boundary. Services without a registry use the no-op port; they do not change business
delivery semantics when telemetry is unavailable.

Trade Ledger and Trading Query both expose the native Micrometer Prometheus registry at
`/actuator/prometheus` by default in `application.yaml`.
Trading Query's security chain permits only an exact GET of that exposed endpoint;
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
the service identity and the active Spring profile (`SPRING_PROFILES_ACTIVE`) supplies the ECS
service environment. Runtime
events add safe structured operation/outcome fields; command or correlation identities may be
added when required, but Secrets, full account payloads, and raw FIX payloads remain prohibited.

## Dashboards and alerts

Dashboards make the ordered execution path, outbox health, matching progress, synchronous dependency
health, and recovery readiness visible together. Alerts should detect growing consumer lag, aging
unpublished events, unresolved recovery state, loss of matching progress, dependency error spikes,
and unhealthy or unready workloads. Thresholds are environment-specific operational configuration,
not fixed in this target specification.
