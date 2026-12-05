# Risk, Account and dependency CDC verification

## Evidence layers

The current component entry point is `./gradlew verifyCdc` (Java 25 and
disposable Docker/Testcontainers dependencies required). Its Gradle owner is
[`tools/dependency-tests/build.gradle.kts`](../../tools/dependency-tests/build.gradle.kts):
ordinary dependency contract tests, the live `cdcTest` selection, and the
shared recovery-verifier tests are required. This test scope is **not**
a deployed Kubernetes or complete-Local certification.

The evidence layers are deliberately separate:

| Layer | Required observation |
| --- | --- |
| Account application | `AccountReservationApplicationServiceTransactionTest` checks Account authority mutation and lifecycle outbox insertion/rollback in one transaction |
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
Uncommitted writes do not count as delivered. RF1 and RF3 fixtures cover
connector pause/resume, broker outages and actual Connect-process termination,
including redelivery of the same durable event without a fabricated offset
reset. Conflicting duplicate observations must not skip durable progress.
Publication success and downstream exactly-once application are distinct
claims.

Source identity, broker mapping, topic replication and cleanup are verified
against the current run-owned inputs. The tests use fresh networks and
containers, loopback-mapped Kafka/Connect ports and actual PostgreSQL,
Kafka and Connect interfaces; their outcomes are JUnit/Gradle results.
Selected intermediate `progress.json` or bounded failure observations may
exist for pre-send auditability and diagnosis, but final `report.json` or
`failure.json` is not an independent acceptance verdict. A failed cleanup
must fail verification rather than being replaced by an optimistic report.

## Additional transport regression scope

`OutboxCdcIntegrationTest` still selects
`MarketDataCdcPublication`, `MarketDataCdcRecovery` and
`MarketDataCdcResourcePressure` regressions for the existing
`market_data_projection.market_data_events_outbox` source. They verify
the **legacy Projection CDC dependency seam**, including retained intents,
worker/broker recovery, lost slot recovery and critical-capture isolation.
Their RF3/15-partition fixture does not establish current five-owner
Unified Market Data source integrity, public FIX continuity or deployed
recovery. Do not remove these tests until replacement coverage is
explicitly reviewed under the test lifecycle policy.

The RF3 intact-WAL scenario independently waits for the dedicated probe
partition's two surviving in-sync replicas, rather than assuming readiness
from the output partition. It verifies their run-owned broker identities
and port bindings before constructing the fresh producer. The stopped
broker remains stopped; the probe still requires exactly one acknowledged
record, and full publication/checkpoint recovery after broker restoration
remains mandatory. An unknown probe ACK remains a test failure.

The current Unified Market Data source and Local contract belong to
[ADR-0018](../adr/0018-single-five-owner-topology-and-unified-market-data.md),
[`services/unified-market-data`](../../services/unified-market-data) and
[`UnifiedMarketDataIsolationKubernetesTest`](../../tools/kubernetes-tests/src/test/java/com/simplematch/tools/kubernetes/UnifiedMarketDataIsolationKubernetesTest.java).
Component-level CDC success is neither the Unified fault acceptance gate nor
a substitute for the blocked #285 deployment prerequisites.

## Execute, diagnose and report

```sh
export KAFKA_OPTS="${KAFKA_OPTS:-} -XX:NativeMemoryTracking=summary"
./gradlew :tools:dependency-tests:test :tools:recovery-evidence-verifier:test
./gradlew verifyCdc
```

Perform the applicable [Docker preflight](../development/development-workflow.md#deployment-tests)
before live tests. `verifyCdc` runs the component owner's live tests anew
while retaining normal dependency/build caches. Inspect Gradle/JUnit test
results and the run-owned diagnostic directory for a failure; distinguish
unknown Kafka ACK from confirmed delivery, and source identity drift from
actual transport faults. Repeat source-aligned verification after a fix,
without changing required tests or overriding errors.

The Hosted [CDC workflow](../../.github/workflows/ci-cdc.yml) checks the
GitHub checkout SHA, validates manifests, runs `verifyCdc` and retains
native test reports. Source-aligned Java quality and Flyway verification
remain independently required when their contracts change.

For complete Local acceptance, including Kubernetes runtime and cleanup,
use the [Local runbook](local-production-like-certification.md). Historical
Connect worker-loss experiments, outbox migration timelines, obsolete CLI
interfaces and older public-path recovery proposals are kept only in the
[archived CDC record](archive/cdc-publication-verification-legacy.md);
they are not instructions to operate or certify the current topology.
