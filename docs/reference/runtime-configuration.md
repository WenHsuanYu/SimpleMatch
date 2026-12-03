# Configuration Runbook

Spring's `Environment` is the only SimpleMatch runtime configuration authority. The retired
`SIMPLEMATCH_CONFIG` JSON file, `config/simplematch.json`, and the legacy
`simplematch.fix-gateway.*` aliases are not read.

## Environments

Exactly one environment profile is active: `local`, `test`, `staging`, or
`production`. Kubernetes is a deployment platform, never a Spring profile. Every service defaults to
`local`; deployments select another profile with
`SPRING_PROFILES_ACTIVE`.

The profile and `simplematch.environment` must agree. The same canonical property names bind in
every profile. The base
`application.yaml` supplies safe, non-secret defaults and the profile file supplies only the
environment identity. Default Taiwan-market configuration is `TWD` and `Asia/Taipei`.

## Precedence

For one property, the effective order is:

1. Test-only properties and command-line arguments.
2. Environment variables, including canonical relaxed names such as
   `SIMPLEMATCH_KAFKA_BROKERS`.
3. Kubernetes ConfigMap and Secret Config Data imports when Kubernetes support is enabled.
4. Profile-specific `application-{profile}.yaml`.
5. Base `application.yaml` and typed-property defaults.

Spring's normal Config Data rules apply within each source. Do not create two different deployment
sources for the same key: the startup validator rejects any overlap between Kubernetes ConfigMap and
Secret keys.

## Typed Ownership

`EnvironmentProperties`, `KafkaProperties`, `PostgresProperties`, `RedisProperties`,
`GrpcProperties`, `ObservabilityProperties`, and `MarketProperties` are the
independently bindable capability owners under the existing `simplematch.*` namespace. The former
shared root facade has been removed; these modules preserve the existing property keys and
defaults.
`QuickFixGatewayFileProperties` owns gateway paths, `QuickFixGatewayRuntimeProperties` owns owner
identity and feature flags, and `QuickFixGatewayRiskClientProperties` owns risk-client policy under
the unchanged `simplematch.quickfix-gateway.*` namespace.
Query Service owns the read-side PostgreSQL schema and consumes final Matching and Account lifecycle
facts asynchronously. Its four current Local HTTP business reads use short, authorized PostgreSQL
snapshots directly; they do not use Redis response-cache reads or writes. The optional Redis
adapter remains wired for selected cache/rebuild operations, but it is not an HTTP fallback
authority and is disabled by the Local no-op configuration.
Account Authority consumes `GrpcProperties` for its account-service target and `PostgresProperties`
for its datasource, so its runtime and persistence wiring depends only on the required capabilities.
Account's datasource is created by the shared Boot auto-configuration from the canonical
`simplematch.postgres.dsn`; Account supplies only its `account_service` schema and pool policy.
The `spring.datasource.*` namespace is not a competing source for this service, and Flyway remains
owned by the service's explicit migration configuration rather than datasource startup.
The shared PostgreSQL URL adapter preserves TLS query parameters such as `sslmode=verify-full` and
`sslrootcert` when a PostgreSQL URI is used. Account and Risk gRPC servers and the Risk v2 client
default to local plaintext but require complete certificate, private-key, and trust-certificate
paths before enabling mTLS in staging or production.
Risk Admission consumes `GrpcProperties`, `KafkaProperties`, and `PostgresProperties` for its
account client, policy-aware outbox, runtime, and datasource. The completed #126 cutover loads the
approved startup Market Reference Artifact, persists its identity and explicit partition with the
Admission, and removes production Risk fallback to runtime Market Reference topics or hashing.
QuickFIX Gateway consumes `EnvironmentProperties` for its runtime identity, `GrpcProperties` for the
risk-service channel, and `KafkaProperties` for final Matching Event consumption. The former
`orders.commands` compatibility publisher is retired. Gateway-local paths,
features, and retry policy remain owned by its service-specific property modules. Its live admission
collector uses the same Spring Kafka security properties as the service consumer, so SASL/TLS is
not bypassed by a second Kafka configuration path.
The configured QuickFIX sessions are validated before engine startup: BeginString fits the existing
8-character column, and sender/target CompID, SubID, LocationID and session qualifier each fit their
64-character columns. Optional components may be empty. Complete serialized identities use TEXT
for durable delivery and may exceed 256 characters; see the
[Gateway session settings contract](../../services/quickfix-gateway/README.md).
The offline Market Reference builder is not a Spring runtime and has no `simplematch.*` runtime
configuration namespace. Its source, artifact, and approval command contract is documented in
[the Market Reference approval workflow](../operations/market-reference-approval-workflow.md).

Useful canonical keys include:

- `simplematch.kafka.brokers`
- `simplematch.kafka.topics.*`
- `simplematch.postgres.dsn`
- `simplematch.grpc.targets.*`
- `simplematch.market.currency` (`TWD`)
- `simplematch.market.time-zone` (`Asia/Taipei`)
- `simplematch.quickfix-gateway.owner-id`
- `simplematch.quickfix-gateway.quickfix-config-path`
- `simplematch.quickfix-gateway.wal-path`
- `simplematch.quickfix-gateway.fix-security.counterparties` (defaults to an empty list, denying
  every FIX Logon; each secret-provisioned entry requires complete acceptor-side `session-id`,
  `username`, `password`, and an `account-ids` UUID allowlist)
- `simplematch.quickfix-gateway.fix-security.key-store-password` and
  `simplematch.quickfix-gateway.fix-security.trust-store-password` (secret-only values resolving
  `FIX_KEY_STORE_PASSWORD` and `FIX_TRUST_STORE_PASSWORD` in the QuickFIX configuration; mandatory
  when starting the TLS acceptor). FIX requires `SocketUseSSL=Y`, `NeedClientAuth=Y`, and explicit
  key/trust stores in every effective session. See the
  [FIX provisioning contract](../../services/quickfix-gateway/README.md#fix-authentication-and-account-authorization).
- `simplematch.quickfix-gateway.live-observation.enabled` (defaults to `false`; the Kubernetes
  Gateway ConfigMap enables the production collector)
- `simplematch.quickfix-gateway.live-observation.request-timeout` (defaults to `1s`; bounds each
  internal HTTP or Kafka Admin operation)
- `simplematch.quickfix-gateway.live-observation.collection-timeout` (defaults to `3s`; bounds one
  complete all-or-nothing observation and must be shorter than `operations.stale-status-after`)
- `simplematch.quickfix-gateway.live-observation.interval-millis` (defaults to `1000`; starts a new
  collection after the previous scheduled attempt completes)
- `simplematch.quickfix-gateway.operations.stale-status-after` (defaults to `5s`; a previously
  healthy fact older than this is no longer proof of current safety and requires a new-order pause)
- `simplematch.risk-service.scheduling-enabled` (defaults to `true`; set to `false` only when
  background admission recovery must be disabled, such as a narrow context test)
- `simplematch.risk-service.cdc-delivery.enabled` (defaults to `false`; the local Kubernetes
  profile enables the Risk-owned Kafka delivery observer)
- `simplematch.risk-service.cdc-delivery.fixture-records-allowed` (defaults to `false`; only the
  disposable local Kubernetes certification overlay enables this to acknowledge the explicitly
  marked native Matching fixture records; never enable it in staging or production)
- `simplematch.risk-service.cdc-delivery.consumer-group` (defaults to `risk-cdc-delivery`; the
  durable Kafka group whose committed offsets gate metric refresh)
- `simplematch.risk-service.cdc-delivery.refresh-interval` (defaults to `5s`; controls bounded
  durable lag refresh scheduling)
- `simplematch.risk-service.cdc-delivery.query-timeout` (defaults to `5s`, range `1ms` through
  `10s`; bounds Kafka Admin progress queries)
  The `1ms` floor prevents a positive sub-millisecond duration from truncating to an immediate
  timeout; it is not a latency SLO, so deployments should retain the `5s` default unless a shorter
  budget is justified by measured environment latency.
- `simplematch.risk-service.admission.maximum-metric-age` (defaults to `30s`; stale CDC evidence
  fails closed for new Risk admission)
  Multiple Risk replicas serialize durable CDC lag refreshes with a PostgreSQL row lock held
  through the backlog scan and update in one `READ COMMITTED` transaction. An equal or older
  measurement timestamp is rejected without replacing the committed metric or extending its
  freshness. Failed or deferred refreshes leave the previous metric to age out. This timestamp
  ordering assumes synchronized replica clocks; clock skew can defer a healthy replica's
  refresh until its clock catches up. Admission also rejects future-dated metric timestamps.
- `simplematch.query-service.security.schema-version` (required for HTTP serving; only `1`)
- `simplematch.query-service.security.policy-version` (required positive approved version)
- `simplematch.query-service.security.principals` (nonempty immutable registration list; stable
  `id`, `status` ACTIVE/DISABLED/RETIRED, canonical `account-grants`, explicit `operations-read`)
- `simplematch.query-service.security.credentials` (nonempty list; independent `id`, `principal-id`,
  lowercase SHA-256 `sha256`, `enabled` and required `expires-at`; no plaintext credentials)
  The complete security policy belongs to the existing Query Secret/import source in the Lab;
  do not split competing mappings across ConfigMap and Secret. Spring Environment remains the
  resolution authority. HTTP startup rejects missing/invalid policy; updates require restart.
  See [the current Query security contract](../../services/docs/query-service/README.md#current-http-security-boundary)
  for private fixture provisioning, stateless route rules and verification boundaries.
- `simplematch.query-service.rebuild.http-enabled` (defaults to `false`; enables only the
  authenticated operator reset seam)
- `simplematch.query-service.rebuild.operator-token` (required when the reset seam is enabled;
  never commit or persist the token)
- `simplematch.query-service.redis.command-timeout` (defaults to `2s`; maximum `10s`; bounds one
  optional Redis-adapter command; the four current HTTP business reads do not run it)
- `simplematch.query-service.redis.connect-timeout` (defaults to `500ms`; maximum `10s`; bounds
  establishing a Redis connection)
- `simplematch.query-service.redis.endpoint` (one `host:port`; absent locally, preserving the first
  shared `simplematch.redis.endpoints` entry; managed overlays use a separate Query TLS endpoint)
- `simplematch.query-service.redis.security.tls-enabled` (required in staging and production when
  the cache is enabled; local/test defaults preserve the disposable plaintext lab)
- `simplematch.query-service.redis.security.trust-certificate-path` (required mounted PEM CA bundle
  when TLS is enabled; the client always verifies both the certificate chain and hostname)
- `simplematch.query-service.redis.security.username` and `.password` (required dedicated,
  non-`default` ACL credentials when TLS is enabled; supplied by `query-service-secrets` in managed
  overlays; credentials are rejected with plaintext transport)

Query checks the effective Redis security settings at its connection factory, so an environment or
command-line override cannot disable TLS in staging or production. Local HTTP business reads remain
PostgreSQL-only regardless of an optional Redis adapter's presence; Redis is not the fallback for
these reads. See the [Query Redis provisioning and rollout
contract](../../deploy/k8s/README.md#query-redis-transport-and-acl-contract) for ACL limits and the new
managed cache namespace.

The query-service rebuild adapter is disabled by default. A bounded local or CI certification run
may enable it with `SIMPLEMATCH_QUERY_SERVICE_REBUILD_HTTP_ENABLED=true` and supply the transient
`SIMPLEMATCH_QUERY_SERVICE_REBUILD_OPERATOR_TOKEN`; both variables are Spring `Environment`
overrides, and the token must be generated and removed by the run rather than stored in a manifest.

The operator replay reset owns an eight-second PostgreSQL transaction timeout; a timeout rolls
back the durable reset and the HTTP operation fails closed.

**Historical Query-isolation Shell probe (retired):**
`SIMPLEMATCH_QUERY_ISOLATION_PROBE_SECONDS` and
`SIMPLEMATCH_QUERY_ISOLATION_COMMAND_TIMEOUT_SECONDS` previously bounded
repeated Kubernetes observations. They are **not consumed by the selected
Java/Jupiter Local scenario** and are not current runtime configuration knobs.
The former nominal one-second sample count was not a hard wall-clock deadline.

The current `KubernetesQueryActiveProcessing` instead captures the owned
Query Pod/CRI-task identities, scales the singleton Query Deployment to zero,
uses a fixed bounded stop fence (`Duration.ofSeconds(20)`), and releases one
public FIX IOC while Query remains absent. It requires correlated matching,
critical-consumer and independently live Unified Market Data observations
before restoring the original Query deployment. This is an executable-source
contract, **not** evidence that the latest Local `verifyAll` ran successfully.

## Java Matching topology selection

The following selectors describe source that still supports both topology profiles.
[ADR-0018](../adr/0018-single-five-owner-topology-and-unified-market-data.md)
accepts one five-owner target and retires Standard after implementation.
Do not infer completed source retirement or current Local certification from the accepted decision.

The Gate 3 Java Risk, Gateway, and final Matching-event consumer boundaries select one of
`STANDARD_15_150` or `LOCAL_5_400` using the common Spring property
`simplematch.matching.topology-profile` (`SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE`). The existing
Standard service defaults remain explicit in their application configuration. A disposable Local
five-owner session must select `LOCAL_5_400` consistently in each participating process and use
the separately approved Local Market Reference Artifact; selecting one topology while mounting
the other topology's artifact fails startup validation. This is a startup-only choice.

The selected profile defines the expected Matching owner and Kafka partition set (0 through 4
for Local; 0 through 14 for Standard). The verified Artifact determines each instrument's command
route and the matching trading-session barrier identity. Downstream transport checks enforce the
selected physical partition range while preserving the common 0-through-14 wire contract,
Event IDs, Kafka record keys, and existing consumer acknowledgment/progress semantics. Gateway
admission continues to depend on Matching, Persistence, Account, and QuickFIX progress, not
Query or Market Data. The five-owner Kafka/Kubernetes composition and live public FIX AC4 are
separate later-gate certifications; no deployment result is implied by this Java contract.

## Native Matching capacity

The C++ Matching executable uses `MATCHING_*` environment variables at startup. These variables
are not Spring configuration properties. `MATCHING_TOPOLOGY_PROFILE` is required and accepts only
`STANDARD_15_150` or `LOCAL_5_400`. The Standard topology retains 15 partitions with at most
150 assigned books per partition. Its default capacities are 1,024 resting orders per side per
book, 1,024 input slots, 524,288 output slots, 524,288 pending publications, and 500,000
distinct command fingerprints. The base Matching StatefulSet explicitly selects Standard.

The Gate 2 Native Local profile uses five partitions (`0` through `4`) with a maximum of 400
assigned books per owner. The approved Local Artifact currently assigns `386/386/386/386/385`
books, respectively; the 400-book limit is a capacity bound, not the actual allocation.
`LOCAL_5_400` requires `MATCHING_ENVIRONMENT=local` and exactly 1,024 input slots, 1,048,576
output slots, 819,201 pending publications, 1,000,000 distinct fingerprints, and 1,024 resting
orders per side per book. The Native process validates the selected profile, partition, Artifact,
Open Barrier, and capacities before accepting input. This is a Local Native implementation; Local
deployment and certification belong to the later Gate, not this profile's unit-test evidence.

The Kubernetes base retains the same local-size capacity. The `local` overlay has lower CPU and
memory requests and does not require dedicated CPUs. The `staging` and `production` overlays select
the shared high-capacity patch: 4,096 resting orders per side, 2,097,152 output slots, 1,500,000
pending publications, and a provisional budget of 4,000,000 distinct commands per partition.

With 150 books, the Standard fill-once scenario requires at least 307,201 distinct commands, including
one Open Barrier. The high-capacity fill-cancel-refill scenario requires at least 3,686,401. The
distinct-command limit counts different command identities over the coordinator's lifetime. It is
not the number of currently resting orders. Standard 150-book fill-once behavior remains covered;
staging and production remain offline configuration templates whose configured
values are checked for consistency, not subjected to full trading-day workloads.

An optional offline Core-only test has already processed all 3,686,401 high-template commands
without a memory-limit failure. Constructor and fingerprint-map proxy observations are recorded
as additional measurements in the
[`Issue #217 capacity evidence`](../verification/archive/matching-capacity-issue-217.md), not as
staging/production acceptance requirements.

These capacities do not expire fingerprints automatically. Changes to retention or memory policy
must preserve Kafka replay, duplicate detection, publication-before-commit, and Lease fencing.

## Kubernetes

Each Spring service defaults to `optional:kubernetes:` through Config Data for local use. A
Kubernetes workload sets
`SIMPLEMATCH_KUBERNETES_CONFIG_IMPORT=kubernetes:` and
`SIMPLEMATCH_KUBERNETES_ENABLED=true`, so an unavailable required source fails startup instead of
being silently skipped. The configured sources are
`simplematch-platform-config`, `{service}-config`, and `{service}-secrets`. The client uses named
reads and least-privilege RBAC.

`staging` and `production` fail startup unless a Kubernetes ConfigMap and a Kubernetes Secret are
both present.
`simplematch.postgres.dsn` must come from the Secret in those environments. The external service
Secret uses the `postgres_dsn` key, which the workload maps through `SIMPLEMATCH_POSTGRES_DSN` to
that canonical property. Startup compares the effective resolved property with the Secret value
exactly, so a higher-precedence environment override cannot replace the Secret transport contract.
Secrets are externally provisioned; no Secret value, DSN credential, token, or password is committed
to this repository.
`deploy/k8s/quickfix-gateway-configuration-rbac.yaml` is the reference RBAC shape, and
`deploy/k8s/simplematch-platform-configmap.yaml`
contains only non-sensitive data.
The complete cross-service base/overlay contract and external Secret keys are documented in
[`deploy/k8s/README.md`](../../deploy/k8s/README.md#cross-service-base-and-overlays), with a local
rendering gate in [`manifestCheck`](../verification/manifest-validation.md).

The Risk and Account Debezium connector templates resolve their database usernames and passwords
from Kafka Connect environment variables. Those environment variables must be injected from a
Kubernetes Secret, and the local production-like certification registers both owner-scoped
connectors before declaring the Java workloads ready.

The following ADR-0013 Market Data publication and Streamer settings describe the
retained legacy path. The Local #270 Unified Market Data implementation instead
consumes `matching.events` directly and publishes committed gRPC snapshots.
ADR-0018 retires the legacy path from the accepted project-wide target, without
claiming that all source and configuration retirement is complete.
The legacy projection's
`simplematch.market-data-projection.marketdata-events.topic` selects the durable intent's
destination (default `marketdata.events`); the dedicated Debezium connector routes the original
binary payload by that field. Application polling settings `marketdata-events.enabled`,
`dispatch-batch-size` and `dispatch-interval` are retired from the projection runtime.
The Local deployment must establish the capture boundary before enabling projection writes.
No staging or production CDC configuration is certified by this change.

### Unified Market Data Local runtime and offline rebuild (#282)

The dedicated Java 25 `unified-market-data` application consumes the five retained
`matching.events` partitions directly and serves committed complete snapshots over
client-authenticated gRPC. It is a separate runtime from the retired Projection and
Streamer. Its standalone process requires `SPRING_PROFILES_ACTIVE=local` and the
following values; startup fails closed if the source identity or credentials are
absent or inconsistent:

- `SIMPLEMATCH_POSTGRES_DSN`: runtime-only Secret DSN authenticated as
  `unified_market_data_runtime`, never the Flyway migrator or shared schema owner.
- `SIMPLEMATCH_UNIFIED_KAFKA_BOOTSTRAP` and
  `SIMPLEMATCH_UNIFIED_KAFKA_GROUP_ID`: retained Matching Kafka source and consumer
  group. A committed PostgreSQL next offset, not the group's offset, determines seek.
- `SIMPLEMATCH_UNIFIED_GENERATION_ID`, `SIMPLEMATCH_TRADING_SESSION_ID`,
  `SIMPLEMATCH_TRADING_DAY`, `SIMPLEMATCH_MARKET_REFERENCE_SHA256`,
  `SIMPLEMATCH_ROUTING_ALGORITHM_VERSION`, and `SIMPLEMATCH_MATCHING_IMAGE_DIGEST`:
  immutable, operator-pinned generation and source identity. The SHA-256 and Matching
  digest are not interchangeable.
- `SIMPLEMATCH_UNIFIED_GRPC_PORT`, `SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED=true`,
  `SIMPLEMATCH_GRPC_SECURITY_CERTIFICATE_PATH`,
  `SIMPLEMATCH_GRPC_SECURITY_PRIVATE_KEY_PATH`, and
  `SIMPLEMATCH_GRPC_SECURITY_TRUST_CERTIFICATE_PATH`: bounded mTLS listener and
  server/client-trust files. The certificate and key are mounted from a run-owned Secret.

The `unified-market-data rebuild` offline subcommand requires the existing Local
source identity, but **replaces** the runtime DSN with the separate restricted
`unified_market_data_migrator` Secret DSN. It additionally requires
`SIMPLEMATCH_BOOTSTRAP_RUN_ID`, `SIMPLEMATCH_BOOTSTRAP_DATABASE`, and
`SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER` from an independently attested disposable
Local run, not inferred from the DSN. It compares the actual PostgreSQL identity and
persisted source generation before requiring a typed confirmation. This command
does not stop a controller, prove termination of old processes and streams, publish
a replacement ConfigMap, or restart a Pod; deployed exclusion and startup sequencing
belong to #285/#268. These prerequisites may not be bypassed to make Local CI pass.
See the [dedicated owner contract](../../services/unified-market-data/README.md)
and [Local operation guide](../../services/docs/platform/unified-market-data-local.md).

### Retired Streamer configuration (historical; not the Unified runtime)

The following settings describe the retained legacy implementation and do **not**
apply to the accepted #282 Unified Market Data service or its Local manifest.
They must not be used to enable a second publication, Streamer or Projection.

The historical Local Streamer owns `marketdata_streamer.accepted_market_data_snapshot` and
`marketdata_streamer.snapshot_identity_fingerprint` in PostgreSQL.
It uses the existing `simplematch.postgres.dsn` and shared datasource configuration, with a
four-connection pool. Run the owner Flyway migration before enabling the Streamer; runtime
Flyway remains disabled. Valid snapshots advance the durable instrument sequence before
fan-out and manual Kafka acknowledgment. Storage failures are retried without a finite
discard threshold; malformed records and conflicting identities are logged and acknowledged
without publication. V2 records immutable 32-byte Event IDs and 32-byte business fingerprints
for accepted and otherwise valid stale snapshots, excluding only observation timestamps from
the fingerprint. A previously retained V1 latest row is recorded before replacement. It cannot
reconstruct superseded V1 identities; fresh Local history is the supported scope. The identity
table grows with distinct observed identities; no automatic cleanup or measured capacity claim.
The existing `latest` offset-reset policy is unchanged; it does not establish a complete
bootstrap for a new consumer group. Each gRPC subscriber registers for live updates before
its delivery thread reads the committed latest snapshot set. The initial set is delivered
separately from the bounded live queue, using the existing symbol filter and a per-instrument
sequence watermark to discard overlapping older/equivalent versions. A new subscription can
recover the durable latest view without a new Kafka delivery. Transport readiness and terminal
callbacks stay on the subscriber delivery path; a full live queue terminates that subscription
without blocking the publisher. The subscriber bulkhead counts terminating delivery loops until
they exit. Bootstrap uses a single read of the latest table and retains a snapshot set and
watermark per active subscriber; no database connection is held during network delivery.
Measured bootstrap/receipt resource budgets remain #252 work, not a claim of bounded total
PostgreSQL or gRPC transport memory. Network delivery is not exactly once.

## Local CDC verification harness

The following environment variables belong only to the local/CI CDC verification harness. They are
not Spring `Environment` properties and do not create a second runtime configuration authority for
Risk or Account services:

- `SIMPLEMATCH_CONNECT_OFFSET_FLUSH_INTERVAL_MS` sets the Compose offset-flush interval.
  The optional profile is `deploy/compose/kafka-connect.local.yml`.
  The default is `60000` milliseconds.
  The Testcontainers CDC test owns its own worker configuration and verifies a source checkpoint
  before publication, then confirms it remains unchanged before the controlled crash.
  S2 removes `SIMPLEMATCH_CDC_COMPOSE_PROJECT` with the former Compose test harness.
- `SIMPLEMATCH_CDC_OBSERVER_TIMEOUT_SECONDS` was the deadline for the
  **retired** Kubernetes Risk CDC outage/recovery observer. Issue #202 removed
  that standalone observer, so this variable and its former `180`-second
  default do not select an active `verifyCdc` test.
The historical Kubernetes observer read `maximum-metric-age` from the
deployed `risk-service-config` ConfigMap and rejected stale or future-dated
evidence. The present Java/Testcontainers CDC tests have their own time budgets.

## Local dependency resilience harness

These variables belong only to the focused PostgreSQL, Redis, and Kafka recovery diagnostic. They
are command-line harness inputs, not Spring properties or workload configuration:

- `SIMPLEMATCH_RESILIENCE_NAMESPACE` optionally selects an existing disposable namespace owned by
  `local-resilience` or `local-production-like-certification`; the command still validates its
  ownership labels and refuses an unowned or missing namespace.
- `SIMPLEMATCH_RESILIENCE_NAMESPACE_RUN_ID` is required for a state-changing diagnostic and must
  exactly match the selected namespace's `simplematch.io/run-id` label. It is optional only for
  `--dry-run`, which performs no namespace or workload inspection.
- `SIMPLEMATCH_RESILIENCE_DEPENDENCY_EVIDENCE_DIR` optionally selects an empty output directory;
  otherwise the diagnostic writes one report below
  `out/resilience/dependencies-<diagnostic-run-id>/`.

The focused command also accepts `--cluster`, `--context`, `--namespace-run-id`, `--fault-mode`,
`--deadline-seconds`, and `--evidence-dir` as explicit invocation options. The default canonical cluster is
`simplematch-live`, the default context is `kind-simplematch-live`, and the deadline may not exceed
300 seconds. **The default `--fault-mode worker-stop` stops an entire kind
worker container, potentially affecting other namespaces. A namespace run-id
does not prove exclusive cluster/worker ownership.** Obtain explicit owner
authorization and check the complete worker blast radius before that mode;
for a strictly namespace-owned Pod fault, select `--fault-mode pod-restart`
explicitly, without claiming worker-loss recovery. See
[operator safety](../operations/operation-manual.zh-TW.md#133-依賴生命週期-focused-diagnostic).
The tool never applies manifests or deletes the caller namespace; PostgreSQL's durable marker
row and Kafka's run-owned marker topic are cleaned only after their observations are captured, with
cleanup attempted under a shared 30-second failure budget. Cleanup failure makes the diagnostic fail
closed. If Kafka reports an uncertain marker creation outcome, the diagnostic does not delete the
topic because ownership cannot be proven; inspect that exact topic before any manual cleanup. Its
report is focused diagnostic evidence and supports only the Kafka recovery property it actually
observes; it cannot be promoted to a broader resilience or production certification claim.

## Change Policy

Configuration is startup-only in staging and production. Apply a validated ConfigMap or Secret
change, then perform a controlled rolling restart. Do not enable automatic refresh for admission,
routing, session, or transport policy. Local and test changes take effect on process restart.

## Routing Policy

The offline artifact contract requires one externally checksummed final
`market_reference.json` for each trading day and selected topology.
The current builder retains independently approved Standard artifacts under
`config/market-reference/approved/YYYY-MM-DD/` and Local 5/400 artifacts under
`config/market-reference/approved/local/YYYY-MM-DD/`. These dual-profile paths
are transitional source behavior, **not** final ADR-0018 global source retirement;
the selected Local runtime uses the independently approved Local artifact.
The builder generates either an immutable ConfigMap or a digest-pinned OCI
data-image delivery fragment. Risk
and Matching load and validate the same mounted file at startup through their owned artifact
loaders. See the [artifact contract](market-reference-artifact-contract.md) for the shared input
and the [historical Phase 1 inventory](../status/archive/phase-1-capability-inventory.md)
for original source-scoped evidence. Current implementation and Local acceptance
must be checked against active source, selected configuration, tests and Issues.
Runtime startup properties select the mounted input; the artifact remains the immutable daily data
authority. The offline capability has no runtime publication topic, outbox, or lookup API.

The source-compatible v1 submission adapter is not registered as a production Spring service while
its wire contract lacks the venue and authoritative artifact route. The v2 artifact-backed
Admission path is the only production ingress; every accepted route persists its artifact identity,
routing algorithm version, and explicit partition. There is no nullable policy-identity compatibility
window in the current pre-release schema.
