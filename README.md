# SimpleMatch

SimpleMatch is a target design for an event-driven matching system: a C++ matching core with Java
and Spring Cloud services around it. The repository is a single polyglot monorepo; Java services use
Gradle and native components use CMake.

This README describes the intended architecture only. It does not claim that every service,
integration, or operational mechanism is already implemented.
ADR-0018 selects one five-owner Matching topology and source-backed Unified Market Data.
ADR-0019 selects separate PostgreSQL Bootstrap, owner-scoped Flyway V1 and runtime grants.
Neither decision alone establishes deployment or complete Local certification.

## Goals and non-goals

SimpleMatch aims to separate order admission, risk checks, matching, durable projections, and
market-data distribution while retaining a narrow, deterministic matching boundary. It combines
synchronous gRPC admission with ordered, replayable Kafka event flows and exposes FIX 4.4 through
QuickFix/J.

It is not intended to split into separate repositories or to make the matching path depend on
downstream persistence, market-data delivery, or query traffic.

## Intended data flow

```mermaid
flowchart LR
  Client[FIX client] --> Gateway[quickfix-gateway]
  Gateway -->|synchronous admission| Risk[risk-service]
  Artifact[offline Market Reference builder] -->|daily artifact| Risk
  Artifact -->|same daily artifact| Engine[matching-engine fleet]
  Risk -->|partitioned Matching Commands| Engine
  Engine -->|Matching Events| Critical[Persistence, Account, and Gateway]
  Engine -->|Matching Events| Query[query projections]
  Engine -->|Matching Events| UMD[Unified Market Data]
  UMD -->|committed snapshots| Clients[market-data gRPC clients]
```

The first successful client acknowledgement follows durable admission at
`risk-service`; matching and downstream work continue asynchronously. The detailed topology,
ordering, eventing, and reliability decisions are in the
[target documentation index](services/docs/README.md).

## Service landscape

| Capability | Runtime | Intended responsibility |
| --- | --- | --- |
| Offline Market Reference builder | Repository CLI/tool | Official-source validation, stable routing, and one approved daily artifact |
| `quickfix-gateway` | Java, Spring, QuickFIX/J | FIX sessions, durable lifecycle delivery, and operational admission |
| `account-service` | Java, Spring Cloud | Accounts, limits, positions, reservations, and Matching-event application |
| `risk-service` | Java, Spring Cloud | Artifact validation, risk decisions, durable admission, and Matching-command publication |
| `matching-engine` | Native C++; five fixed owners | Deterministic partition-owned order books, replay, and Matching-event publication |
| `persistence` | Java, Spring Cloud | Permanent trades, fills, projections, and critical inbox |
| Unified Market Data | Java, Spring Cloud | Source-backed committed snapshots, bounded public gRPC streams, and independent recovery |
| `query-service` | Java, Spring Cloud | Required Phase 1 PostgreSQL-backed read API for order, execution, account-summary, and active-artifact views; current Local business reads do not depend on Redis |

The former `marketdata-publisher` implementation is retired. Reusable pure Market Reference logic
lives in the offline builder; its runtime database/outbox/Kafka stack is absent from the target
deployment.

## Market Reference builder

The repository CLI builds review-only candidates and approved daily Market Reference artifacts from
official TWSE and TPEx source documents. See the [Market Reference builder guide](config/market-reference/README.md)
for commands, source-file requirements, and the restricted Gradle-cache fallback.

## Documentation

Use the [documentation guide](docs/README.md) to find documents by purpose or system topic.
New contributors can follow the [onboarding path](docs/onboarding/README.md) from system ownership
through local development and a first change. For the full local kind/registry environment, image
publication, certification, resource reporting, cleanup, and troubleshooting, use the
[Traditional Chinese operations manual](docs/operations/operation-manual.zh-TW.md).

Start with the [domain context and context map](CONTEXT.md) for bounded-context ownership and
ubiquitous language. Use then the [service-contract index](services/docs/README.md) to navigate
current source boundaries and the accepted ADR obligations that remain unfinished. Domain-value decisions for
parameter-safe APIs are recorded in
[ADR 0002](docs/adr/0002-domain-values-for-wide-call-boundaries.md). The concrete migration and
intentional exceptions are listed in
the [domain parameter-safety refactor](docs/development/domain-parameter-safety-refactor.md).

The `./gradlew verifyKubernetes` entry builds source-bound images and runs the selected
Kubernetes verification scenario. Its intended RM-1 BUY command check passes through Risk
and `matching.commands`. **The Local RM-1 path is currently blocked:** the dedicated
`RiskMatchingE2eVerifierMain` constructs its Kafka command probe with the
`STANDARD_15_150` partition default; `LOCAL_5_400` has five partitions.
The separate Kubernetes Matching-event observer already passes a selected
`--topology-profile`, but that does not fix the RM-1 verifier Job.
See the [accepted-command E2E runbook](docs/verification/risk-matching-command-e2e.md)
for the exact blocker, execution scope and resource ownership. No current Local RM-1 PASS
is established by the existence of this Gradle task.
The former separate Risk/Kafka Connect restart-and-equivalent-replay operator gate was retired under
[S5's scope decision](docs/plans/archive/shell-test-reduction-s5.md); this entry does not reproduce that
combined no-new-traffic restart claim. Risk and Account
transactional-outbox publication, outage recovery, duplicate delivery, and exact Kafka-record
evidence are mapped in the
[CDC publication verification guide](docs/verification/cdc-publication-verification.md).

The Query replay, PostgreSQL-backed reads, critical-path isolation during Query downtime,
and public IOC active-processing checks are documented in the
[current Query service contract](services/docs/query-service/README.md) and its executable
test owner. [Archived S5 Query evidence](docs/verification/archive/query-service-certification.md)
describes an earlier two-replica/Redis-outage Local topology;
the current Local overlay disables Query Redis and uses one `Recreate` Query Pod.
A new `PASS` requires current-source execution evidence, not the retained Redis verdict.

The exact release scope is defined by the
[Phase 1 Trading Release system boundary](services/docs/architecture/system-boundaries.md#phase-1-trading-release-boundary).
The [archived Phase 1 inventory](docs/status/archive/phase-1-capability-inventory.md) retains its original
release baseline. Use the owning GitHub Issues and current-source evidence for current
implementation and certification status.
