# Risk, Account and dependency CDC verification

## Evidence layers

The current component entry point is `./gradlew verifyOutboxPublicationAndRecovery` (Java 25 and
disposable Docker/Testcontainers dependencies required). Its Gradle owner is
[`tests/architecture/build.gradle.kts`](../../tests/architecture/build.gradle.kts):
ordinary dependency contract tests, the live `cdcTest` selection, and the
shared recovery-verifier tests are required. This test scope is **not**
a deployed Kubernetes or complete-Local certification.

The evidence layers are deliberately separate:

| Layer | Required observation |
| --- | --- |
| Account application | `ReservationServiceTransactionTest` checks Account authority mutation and lifecycle outbox insertion/rollback in one transaction |
| Risk application | `OrderAdmissionApplicationServiceTransactionTest` checks durable admission outcome and Risk outbox atomicity |
| Connector contracts | `CdcConnectorContractsTest` checks owner-specific outbox selection, key, payload, timestamp, partition and header mapping |
| Compiled producer boundary | `CompiledOutboxPublisherGuardTest` rejects direct Kafka producer use from compiled Risk/Account owner classes |
| Live dependency transport | `OutboxCdcIntegrationTest` starts real PostgreSQL, Kafka and Connect; verifies publication, pause/resume, failure and redelivery |
| Verification semantics | `tools/recovery-evidence-verifier` tests typed outbox/probe and publication comparison semantics |

These owners do not create one continuous Account-application-to-Kafka
scenario: the live CDC tests use direct SQL fixtures rather than invoking the
Account application service. A test of the connector must not be described
as complete Account business E2E evidence.

## Risk and Account publication invariants

The current Risk/Account owner migrations and dedicated CDC logins are used
by the live environment. Restricted logins must be able to read exactly their
approved outbox/publication; missing publication or revoked `SELECT` must
fail closed before accepting a running connector. Risk's runtime outbox
role preserves append-only, first-observation identity; mutation must fail.

The verifier correlates the committed outbox identity with Kafka
key/payload bytes, logical timestamp, owner partition, expected Debezium
headers and records after an independently captured Kafka offset baseline.
Uncommitted writes do not count as delivered. The two restricted critical Outbox
publications are tested with RF1/RF3 fixtures, connector pause/resume, broker
outages and actual Connect-process termination, including redelivery of the same
durable event without a fabricated offset reset. Preserve the RF3 topology and
acknowledged-publication checks. Unknown ACK or incomplete checkpoint recovery
is a failure. Conflicting duplicate observations must not skip durable progress.
Publication success and downstream exactly-once application are distinct
claims.

The operator keeps the tested source unchanged and records the revision.
Broker mapping, topic replication and cleanup remain part of the run-owned
integration. The tests use fresh networks and containers, loopback-mapped
Kafka/Connect ports and actual PostgreSQL, Kafka and Connect interfaces.
JUnit/Gradle own results. A failed cleanup fails verification.

## Additional transport regression scope

This component suite does **not** prove current five-partition Unified Market
Data history, public FIX continuity, Local startup, or Kubernetes owner replacement.

The current Unified Market Data source and Local contract belong to
[ADR-0018](../adr/0018-single-five-owner-topology-and-market-data-service.md),
[`services/market-data-service`](../../services/market-data-service) and
[`MarketDataAndCloseVerifier`](../../tests/kubernetes/src/test/java/com/simplematch/tools/kubernetes/MarketDataAndCloseVerifier.java).
Component-level CDC success does not replace Unified fault acceptance or
the deployed prerequisites in the Local runbook.

## Execute, diagnose and report

```sh
./gradlew verifyOutboxPublicationAndRecovery
```

Preserve caller-supplied `KAFKA_OPTS`; for NMT or Kafka runtime option diagnosis,
see [Kafka diagnostics](../agents/kafka-verification-diagnostics.md).

Perform the applicable [Docker preflight](../development/development-workflow.md#deployment-tests)
before live tests. `verifyOutboxPublicationAndRecovery` already depends on the ordinary dependency and
recovery-verifier tests; do not run them separately beforehand. For PostgreSQL,
and CDC together, use `./gradlew :tests:architecture:test :services:trading-query:test verifyOutboxPublicationAndRecovery` to share task
dependencies. `verifyOutboxPublicationAndRecovery` runs the component owner's live tests anew
while retaining normal dependency/build caches. Inspect Gradle/JUnit test
results and the run-owned diagnostic directory for a failure; distinguish
unknown Kafka ACK from confirmed delivery. Repeat source-aligned verification after a fix,
without changing required tests or overriding errors.

Hosted task selection is owned by the [Java workflow](../../.github/workflows/ci-java.yml)
and [Kubernetes workflow](../../.github/workflows/ci-kubernetes.yml).

For complete Local acceptance, including Kubernetes runtime and cleanup,
use the [Local runbook](local-production-like-certification.md).
