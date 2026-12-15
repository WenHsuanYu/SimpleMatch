# Dependency verification

This module owns focused dependency scenarios.
JUnit owns scenarios and assertions. Testcontainers supplies disposable infrastructure.
These tests require no Kubernetes cluster.

Offline tests live in `src/test`, actual transport and subprocess scenarios in
`src/integrationTest`, and shared fixtures in `src/testFixtures`. The ordinary `test` task includes disposable database authority and integrity
checks. Only scenarios with distinct external or fault lifecycles use named tasks.

## PostgreSQL

Run `./gradlew :tools:dependency-tests:test :services:query-service:test` with Docker available.
Local and CI use these owning tests. They run:

- The ordinary dependency contracts.
- Native Flyway API initialization of all six schemas, using the
  actual restricted migrator logins provisioned by the deployment bootstrap SQL.
- PostgreSQL constraint probes.
- Native bootstrap identity, migration authorization and publication rollback.
- The Query PostgreSQL JDBC, HTTP, and concurrency contracts.

Each execution of the disposable database test creates its own databases.
Only the Testcontainers-owned environments receive migrations or fixture writes.
Normal dependency and build caches remain available.
Select the focused database test with
`./gradlew :tools:dependency-tests:test --tests '*DatabaseAuthorityAndIntegrityTest'`.
Gradle Flyway tasks remain separate operational entry points; no nested Gradle.

## Read-only operators

`./gradlew :tools:dependency-tests:postgresLiveTest` accepts the existing
`SIMPLEMATCH_LIVE_POSTGRES_*` environment interface.
It checks primary, TLS, logical WAL, histories, Flyway validation, and query plans.
TLS hostname verification remains required. Connections default to read-only transactions.
It never runs migration or fixture methods.

`./gradlew :tools:dependency-tests:queryPlanTest` accepts the existing
`CI_POSTGRES_*` connection interface.
Set `SIMPLEMATCH_PLAN_DATABASE` and `SIMPLEMATCH_PLAN_SERVICE` before this command.
Both Gradle tests retain their explicit schema and plan assertions.

For example, set `SIMPLEMATCH_PLAN_DATABASE=database_name` and
`SIMPLEMATCH_PLAN_SERVICE=risk-service` with the required `CI_POSTGRES_*`
connection variables. Then run `./gradlew :tools:dependency-tests:queryPlanTest`.
The local migration smoke no longer repeats the table catalog and forced-plan checks.
They do not substitute for deployed application or aggregate certification evidence.

## CDC publication and recovery

Run `./gradlew verifyOutboxPublicationAndRecovery` with Java 25 and Docker. Local and CI use this same entry.
It runs canonical connector contracts, compiled producer-boundary checks, and the shared Java
CDC verifier regressions. Each fresh RF1 and RF3 environment applies canonical Risk and Account
Flyway migrations and observes actual JDBC, Kafka, and Connect REST interfaces.

The scenarios preserve exact event identity, post-baseline offsets, key and payload bytes,
logical timestamps, explicit partitions, the seven Debezium headers, and retained outbox rows.
They cover historical Account event selection, connector pause/resume, all-broker stop/start,
and a forced Connect process exit before source-offset commit. Redelivery must contain the
same durable event after a newly captured Kafka baseline. No offset reset creates that result.
The RF3 fixture checks five Matching partitions, distinct replicas, minimum ISR 2 and disabled unclean election.

Each live task executes again. A run owns its containers and network by a unique run ID.
Kafka and Connect keep run-selected loopback port bindings across actual restart faults.
Formal CDC tests assume exclusive, unchanged committed source; the operator
records the revision. JUnit checks publication correctness without Git polling.
Native Testcontainers closes the owned containers and network, including partial-start failures. Preserve actual fault identities, recovery and ACK assertions, and cleanup failure propagation.
JUnit XML remains available in `build/test-results/cdcTest/`.

Live CDC uses the recovery-evidence-verifier Java test fixtures directly. The Java Class-File API guard checks actual owner classes with a rejecting producer fixture.

Run `./gradlew :tools:dependency-tests:test :services:query-service:test verifyOutboxPublicationAndRecovery` when both PostgreSQL and CDC acceptance are required.
These results establish dependency and transport behavior. Application transactions, full-local
certification, and deployed Kubernetes recovery keep their own acceptance boundaries.
