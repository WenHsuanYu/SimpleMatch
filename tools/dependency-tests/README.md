# Dependency verification

This module owns focused dependency scenarios from the Shell reduction program, [S2 #199](https://github.com/WenHsuanYu/SimpleMatch/issues/199).
JUnit owns scenarios and assertions. Testcontainers supplies disposable infrastructure.
These tests require no Kubernetes cluster.

## PostgreSQL

Run `./gradlew -q verifyPostgres` with Docker, Python 3, and `psql` available.
Local and CI use this same entry.
The entry runs:

- The actual service Flyway configuration and retained operator inventory contracts.
- Missing and wrapper-only runtime-cache seed rejection through the real operational entry.
- The build convention tests, including actual dependency preparation.
- All currently registered Flyway owners' actual Gradle migrate and validate
  tasks, with applied migration evidence. The current build-logic discovery
  includes seven legacy service projects, including the retired
  `marketdata-streamer` owner; this is not proof that the accepted six-owner
  ADR-0019 fresh-schema cutover is complete.
- Existing PostgreSQL constraint probes while service test databases migrate from H2.
- The Query PostgreSQL JDBC, HTTP, and concurrency contracts. Issue #202 retired the
  separate Python collector contract; Query's `postgresJdbcTest` alias runs its Java tests.

Each live invocation creates new databases and executes its checks again.
Only the Testcontainers-owned environments receive migrations or fixture writes.
Normal dependency and build caches remain available.
Nested Flyway tasks use an isolated project cache and the prepared, offline dependency cache.

`postgresTest` runs the dynamically discovered Flyway-owner database scenario
alone (currently seven legacy service projects).
The ordinary module `test` task runs the inventory and runtime-cache rejection cases without Docker.
The tests retain the versioned migration files and their service-owned Gradle configuration.
The old source-text checks for Dockerfile and wrapper formatting are retired.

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

S5 retires the Gateway SQL snapshot check, its dedicated fixture/baseline, and its compatibility entry.
The runtime SQL collector remains with its current scenario consumers.

## CDC publication and recovery

Run `./gradlew verifyCdc` with Java 25 and Docker. Local and CI use this same entry.
It runs canonical connector contracts, compiled producer-boundary checks, and the shared Java
CDC verifier regressions. Each fresh RF1 and RF3 environment applies canonical Risk and Account
Flyway migrations and observes actual JDBC, Kafka, and Connect REST interfaces.

The scenarios preserve exact event identity, post-baseline offsets, key and payload bytes,
logical timestamps, explicit partitions, the seven Debezium headers, and retained outbox rows.
They cover historical Account event selection, connector pause/resume, all-broker stop/start,
and a forced Connect process exit before source-offset commit. Redelivery must contain the
same durable event after a newly captured Kafka baseline. No offset reset creates that result.
The retained RF3 fixture currently checks fifteen Matching partitions, distinct
replicas, minimum ISR 2, and disabled unclean election. ADR-0018 replaces the
15-partition target with one five-owner topology. This legacy fixture cannot
certify the final five-owner implementation or its UMD pipeline.

Each live task executes again. A run owns its containers and network by a unique run ID.
Kafka and Connect keep run-selected loopback port bindings across actual restart faults.
Formal CDC tests assume exclusive, unchanged committed source; the operator
records the revision. JUnit checks publication correctness without Git polling.
Native Testcontainers closes the owned containers and network; the 2026-12-09
partial-start cleanup probe verified bind collision and readiness failure,
including retry attempts and anonymous volumes. Reporting-only Docker
inventories and the extra cleanup audit are retired. Actual fault identities
and cleanup failure propagation remain; no additional JSON PASS report is produced.
The unused intermediate JSON progress writer and its helper-only tests
are retired. Actual recovery and ACK assertions remain.
JUnit XML remains available in `build/test-results/cdcTest/`.

Live CDC uses the recovery-evidence-verifier Java APIs directly. The unused CDC
CLI and file-format adapters are retired; the dependency recovery CLI remains
for its separate operational diagnostic consumer.
The former shared CDC Shell library was retired under Issue #202; the selected CDC
verification owner is Java. No migration of a remaining `scripts/lib/cdc-verifier.sh`
caller is pending because that library no longer exists.
S2-A removes the five assigned deployment/verification scripts. The old source-text producer grep is
replaced by a Java Class-File API guard over actual owner classes, with a rejecting producer fixture.

Run `./gradlew verifyDependencies` for the complete S2 PostgreSQL and CDC acceptance.
These results establish dependency and transport behavior. Application transactions, full-local
certification, and deployed Kubernetes recovery keep their own acceptance boundaries.
