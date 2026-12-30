# Deployment

This document describes the accepted deployment target.
[ADR-0022](../../../docs/adr/0022-environment-topology-and-derived-capacity.md)
defines the target topology. [ADR-0019](../../../docs/adr/0019-postgresql-bootstrap-role-and-schema-ownership.md)
defines database provisioning. Neither decision establishes a completed deployment.

## Local composition

Provision PostgreSQL and Kafka before starting the application services.
Start critical Risk, Account, Matching, Trade Ledger, and FIX paths without requiring Market Data availability.
Local has five fixed Matching owners, with Artifact-derived Book counts.
Run one Local `Recreate` application Pod each for Risk, Account, Trade Ledger, and Market Data, and two `RollingUpdate` Pods for Trading Query (`maxUnavailable: 0`, `maxSurge: 1`).
Retain the separate two-worker Kafka Connect group for critical Risk and Account outbox capture.
Market Data reads `matching.events` and commits its projection in PostgreSQL.
It does not require a second Market Data outbox, Connect group, or Streamer.
See [ADR-0018](../../../docs/adr/0018-single-five-owner-topology-and-market-data-service.md).

Use `./gradlew verifyOutboxPublicationAndRecovery` for current component-level CDC contract verification.
It starts disposable PostgreSQL, Kafka, and Kafka Connect resources.
It verifies publication and recovery for the implementation under test.

ADR-0017 requires Risk runtime Outbox authorization before the first CDC observation.
ADR-0019 supersedes ADR-0017's role-creation and migration ordering.
For the accepted target, provision cluster roles before service Flyway V1 migrations.
Apply scoped grants and create named CDC publications before starting Debezium.
Use distinct runtime, migrator, and CDC identities. Verify authorization with authenticated sessions.
Do not expose passwords in SQL logs, process arguments, or published evidence.
See [ADR-0019](../../../docs/adr/0019-postgresql-bootstrap-role-and-schema-ownership.md).
The component-level [CDC verification](../../../docs/verification/cdc-publication-verification.md)
covers Risk and Account publication. Use the [Market Data Local runbook](market-data-service-local.md)
for Market Data recovery.

## Kubernetes target

Kubernetes is the default target deployment environment. Each service exposes readiness and liveness
behavior so traffic reaches only ready instances. Explicit routing and fencing rules control
Matching shard ownership. Service discovery must not decide a shard owner implicitly.

### Fixed Matching fleet

The selected Matching topology has five Local or fifteen Staging/Production owners. Ordinal `N`
owns partition `N` for both `matching.commands` and `matching.events`.
[ADR-0023](../../../docs/adr/0023-native-matching-lifecycle-and-kafka-recovery.md)
selects normal StatefulSet/Kubelet replacement, fixed manual assignment, and a stable
transactional ID per source partition. Matching needs no Lease, ownership RBAC or
Kubernetes API token. Local terminal failure controls remain independent of Kubernetes.

The replacement initializes its Kafka producer, verifies the stable committed boundary
and pinned source/session identities, and replays from offset zero before becoming Ready.
SIGTERM stops intake and readiness; pending-command completion is not required for exit.
Ordinary process termination is distinct from Trading Session Close.
See [Matching fleet recovery](matching-fleet-recovery.md).
Never force takeover while predecessor termination is unknown.
Healthy replacement alone does not revoke Gateway OPEN; actual pause/interruption
or Gateway restart requires manual OPEN after reconciliation and readiness.
The target does not guarantee automatic cross-node takeover; R03 and complete
Local deployment acceptance remain pending.

Matching owns no recovery PVC; preserve Kafka, PostgreSQL and other required durable volumes.
Keep environment-specific CPU, memory, scheduling, and disruption policies distinct.
Neither ADR-0018 nor ADR-0022 reduces Staging or
Production security requirements; resource settings do not certify business capacity.

The daily artifact is published once as a dated immutable ConfigMap and mounted
read-only by Matching, Risk and Trading Query. Consumers derive its snapshot identity from
the mounted bytes. The object must remain available throughout session recovery.

## Service discovery

Use Kubernetes Service DNS as the baseline discovery mechanism when services run inside Kubernetes.
It supplies stable naming, endpoint membership based on readiness, and basic load distribution. gRPC
clients must reconnect or re-resolve endpoints after connection failure or rollout events.

Introduce Consul or a service mesh only when a concrete cross-platform, cross-cluster, or
policy-governance need exceeds Kubernetes Service DNS. Those tools are not a default dependency of
the target architecture.

Each connector reads only one service-owned outbox table. A future service receives an outbox
connector only after it owns authoritative state and durable outbound events.
Consuming an existing topic does not justify a connector. Connector lag, source outbox age, consumer lag,
duplicates, retries, and quarantine counts are operational metrics rather than domain
state.

Trading Query and Gateway use named Secret GET-only RBAC. Use the service-named properties keys for multi-key Secrets; do not grant Secret LIST or substitute ConfigMap read-type.
