# Deployment

This document describes the accepted deployment target and retained legacy contracts.
[ADR-0018](../../../docs/adr/0018-single-five-owner-topology-and-unified-market-data.md)
defines the target topology. [ADR-0019](../../../docs/adr/0019-postgresql-bootstrap-role-and-schema-ownership.md)
defines database provisioning. Neither decision establishes a completed deployment.

## Local composition

Provision PostgreSQL and Kafka before starting the application services.
Start critical Risk, Account, Matching, Persistence, and FIX paths without requiring Market Data availability.
The accepted topology has five fixed Matching owners, with up to 400 Order Books each.
Run one Local application Pod each for Query, Risk, Account, Persistence, and Unified Market Data.
Retain the separate two-worker Kafka Connect group for critical Risk and Account outbox capture.
Unified Market Data reads `matching.events` and commits its projection in PostgreSQL.
It does not require a second Market Data outbox, Connect group, or Streamer.
These statements describe the accepted target, not completed source retirement or deployment.
See [ADR-0018](../../../docs/adr/0018-single-five-owner-topology-and-unified-market-data.md).

The existing Market Data Projection, Streamer, and dedicated Connect path belong to
the superseded ADR-0013 architecture. Their remaining source and tests have a legacy scope.
The older `marketdata-streamer-flyway` Job and `latest` consumer reset policy are not
requirements for the target Unified Market Data service.

Use `./gradlew verifyCdc` for current component-level CDC contract verification.
It starts disposable PostgreSQL, Kafka, and Kafka Connect resources.
It verifies publication and recovery for the implementation under test.
Legacy Market Data CDC results do not certify the Unified Market Data target.

ADR-0017 requires Risk runtime Outbox authorization before the first CDC observation.
ADR-0019 supersedes ADR-0017's role-creation and migration ordering.
For the accepted target, provision cluster roles before service Flyway V1 migrations.
Apply scoped grants and create named CDC publications before starting Debezium.
Use distinct runtime, migrator, and CDC identities. Verify authorization with authenticated sessions.
Do not use the old privileged Flyway V17 role-creation sequence as the target bootstrap.
The legacy V17 and `risk-service-runtime-credentials` Job describe earlier Local implementation.
Their retained tests do not establish the final PostgreSQL provisioning or Secret lifecycle.
Do not expose passwords in SQL logs, process arguments, or published evidence.
See [ADR-0019](../../../docs/adr/0019-postgresql-bootstrap-role-and-schema-ownership.md).
The `verifyCdc` owner uses dynamic host ports and runs both RF1 and RF3 with real
dependency and worker faults.
The retained legacy Market Data case (#250) verifies a durable checkpoint and worker reassignment.
It verifies the output leader change, the total Kafka outage, and eventual exact publication.
Recovery uses the retained slot and offsets. Broker election alone does not prove CDC readiness.
Publication may wait until the broker rejoins. The fixture uses a one-second offset flush.
It also uses zero scheduled rebalance delay. Neither setting establishes deployed recovery time.
See [Market Data projection rebuild](archive/marketdata-projection-rebuild.md) for the intact-slot procedure.

The separate #251 lost-slot case verifies a controlled capture generation from the retained outbox.
It verifies the write fence, exact replay overlap, missing-intent recovery, and subsequent checkpoint.
Use the controlled recovery procedure in the same runbook.
Do not register the obsolete publisher concurrently. Do not reset its offsets.
The isolated fixture does not establish deployed operator execution or resource isolation.

## Kubernetes target

Kubernetes is the default target deployment environment. Each service exposes readiness and liveness
behavior so traffic reaches only ready instances. Explicit routing and fencing rules control
Matching shard ownership. Service discovery must not decide a shard owner implicitly.

### Fixed Matching fleet

The accepted Matching topology has five fixed owners. Ordinal `N` owns partition `N` for
both `matching.commands` and `matching.events`. The target uses
`matching-partition-00` through `matching-partition-04` Lease objects.
A Kubernetes adapter converts the observed Lease holder, partition, and trading session
into a native `PartitionOwnershipPermit`. Kubernetes types do not enter the single-writer core.

The permit starts denied. It permits direct Kafka assignment, replay, matching, publication, and
readiness only for the matching ordinal's current Lease holder. A missed renewal becomes uncertain
immediately and self-fences after five seconds. The replacement waits for PVC attachment and Lease
ownership, then replays from the Open Barrier before becoming Ready. The normal recovery
procedure prohibits force deletion. See [Matching fleet recovery](matching-fleet-recovery.md).

Each ordinal owns a `ReadWriteOncePod` PVC that contains bounded baseline metadata only. The
StorageClass must use a compatible CSI driver. Keep environment-specific CPU, memory,
scheduling, and disruption policies distinct. ADR-0018 does not reduce Staging or Production
security or resource requirements. The legacy 15-owner CPU and node counts do not define
the accepted five-owner capacity.

The reviewed daily artifact normally mounts from an immutable ConfigMap. If its final canonical JSON
exceeds 900 KiB, a digest-pinned OCI data image populates the same mount path through an init
container. Both paths give Risk and Matching the approved artifact bytes.
The artifact must not change while the market is open.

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
duplicates, retries, quarantine, and dead-letter counts are operational metrics rather than domain
state.
