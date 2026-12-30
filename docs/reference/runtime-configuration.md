# Configuration Runbook

Spring's `Environment` is the only SimpleMatch runtime configuration authority. The retired
`SIMPLEMATCH_CONFIG` JSON file, `config/simplematch.json`, and the legacy
`simplematch.fix-gateway.*` aliases are not read.

## Environments

Exactly one environment profile is active: `local`, `test`, `staging`, or
`production`. Kubernetes is a deployment platform, never a Spring profile. Every service defaults to
`local`; deployments select another profile with
`SPRING_PROFILES_ACTIVE`.

The single active Spring profile is the sole environment identity authority (there is no duplicate
`simplematch.environment` property). The same canonical property names bind in every profile; the
base `application.yaml` supplies safe, non-secret defaults and profile files exist only when a
profile genuinely overrides runtime behavior.

## Precedence

For one property, the effective order is:

1. Test-only properties and command-line arguments.
2. Environment variables, including canonical relaxed names such as
   `SIMPLEMATCH_KAFKA_BROKERS`.
3. Kubernetes ConfigMap and Secret Config Data imports when Kubernetes support is enabled.
4. Profile-specific `application-{profile}.yaml`.
5. Base `application.yaml` and typed-property defaults.

Spring's normal Config Data rules apply within each source. Keep credential values in Secrets
and non-sensitive deployment configuration in ConfigMaps.

## Typed Ownership

`EnvironmentProperties` (derived directly from the active Spring profile) and `KafkaProperties`
provide the shared runtime identity and Kafka capabilities under the `simplematch.*` namespace.
`GatewayFileProperties` owns gateway paths, `GatewayRuntimeProperties` owns owner
identity and feature flags, and `GatewayRiskClientProperties` owns risk-client policy under
the unchanged `simplematch.quickfix-gateway.*` namespace.
Trading Query owns the read-side PostgreSQL schema and consumes final Matching and Account lifecycle
facts asynchronously. Its Local HTTP business reads, including selected-day capacity, use short,
authorized PostgreSQL snapshots directly. Trading Query has no Redis cache, configuration, or
rebuild dependency.
Each Boot runtime uses `spring.datasource.url`, `spring.datasource.username` and
`spring.datasource.password` with its owner schema and a restricted runtime login. Flyway uses
its independently provisioned owner connection. PostgreSQL JDBC handles TLS directly.
Account and Risk use Boot-managed gRPC servers on ports 50051 and 50052.
Risk and Gateway each use one factory-managed channel to Account and Risk respectively.
Local uses plaintext; staging and production configure native gRPC TLS with a PEM SSL bundle
containing the certificate, private key and trust certificate, and require client authentication.
Risk Admission loads the approved startup Market Reference Artifact and persists its identity
and explicit partition with the Admission.
QuickFIX Gateway consumes `EnvironmentProperties` for its runtime identity and
`KafkaProperties` for final Matching Event consumption. The former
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
configuration namespace. Its single daily build command is documented in
[the Market Reference daily build workflow](../operations/market-reference-approval-workflow.md).

Useful canonical keys include:

- `simplematch.kafka.brokers`
- `simplematch.kafka.topics.*`
- `spring.datasource.url`, `spring.datasource.username`, `spring.datasource.password`
- `spring.grpc.server.port`, `spring.grpc.client.channel.account.target`,
  `spring.grpc.client.channel.risk.target`
- `spring.grpc.server.ssl.*`, `spring.grpc.client.channel.<name>.ssl.*`,
  `spring.ssl.bundle.pem.grpc.*`
- `simplematch.quickfix-gateway.owner-id`
- `simplematch.quickfix-gateway.quickfix-config-path`
- `simplematch.quickfix-gateway.fix-security.counterparties` (defaults to an empty list, denying
  every FIX Logon; each provisioned entry requires the short acceptor-side `session-id`,
  `username`, `password`, and owning `client-id`).
- `simplematch.quickfix-gateway.fix-security.clients` (trusted provisioned Client ownership:
  `client-id`, `broker-codes`, `account-ids`; Accounts are canonical UUIDs, with no per-session
  allowlist. See the [FIX identity contract](../../services/docs/contracts/fix-gateway.md#fix-session-identity)).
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
  complete all-or-nothing observation). In Local, for collection timeout C, interval I, request timeout R,
  and freshness F, require 2C+I < min(F, 8s) and R+3.5s+2C+I < 12s.
  The 3.5s component-supported drain budget includes margin over the measured 3.015s drain;
  it is not a live SLA. R bounds Kafka measurement uncertainty; 2C+I bounds the next complete
  observation after drain, independent of collection count. Equality is rejected. With R=1s,
  I=1s and F=8s, C=3s is accepted; C=3.25s reaches the drain deadline and is rejected.
  C=3.4s is rejected even though its freshness bound fits. C=3.2s with R=3s is rejected.
  A 4s collection with 10s freshness is rejected by the fixed stall bound.
  Delayed scheduling or evaluation that exhausts the remaining margin still fails closed.
  Local OPEN also applies the fixed 8s stall and 12s continuous-backlog limits to
  critical-consumer durable progress. These downstream limits are conservative reuse
  of the Matching windows, not measured downstream drain times. Explicit OPEN and
  non-Local admission still require caught-up progress. Outside Local the collection timeout
  must remain strictly shorter than the configured freshness bound.
- `simplematch.quickfix-gateway.live-observation.interval-millis` (defaults to `1000`; starts a new
  collection after the previous scheduled attempt completes)
- `simplematch.quickfix-gateway.operations.admission.stale-status-after` (defaults to `5s`, overridden to
  `8s` by the Local Spring profile; a previously
  healthy fact older than this is no longer proof of current safety and requires a new-order pause)
- `simplematch.account-service.trading-day` (`SIMPLEMATCH_TRADING_DAY`):
  required approved trading day (no wall-clock fallback) for eager daily buy-limit initialization,
  active-session reservation enforcement, and unsafe cross-day state gating before Gateway `OPEN`.
- `TZ` (`Asia/Taipei` in `deploy/k8s/base/apps/*.yaml`):
  wall-clock timezone applied across all Kubernetes environments (`local`, `staging`, and
  `production`) for all six Java services and the C++ Matching Engine.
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
- `simplematch.trading-query.market-reference.trading-day` (`SIMPLEMATCH_TRADING_DAY`):
  the approved day for current-order reads; no clock fallback. Missing day fails closed
  for order reads; account execution history has its own explicit date range.
- `simplematch.trading-query.security.schema-version` (required for HTTP serving; only `1`)
- `simplematch.trading-query.security.policy-version` (required positive approved version)
- `simplematch.trading-query.security.principals` (nonempty immutable registration list; stable
  `id`, `status` ACTIVE/DISABLED/RETIRED, canonical `account-grants`, explicit `operations-read`)
- `simplematch.trading-query.security.credentials` (nonempty list; independent `id`, `principal-id`,
  lowercase SHA-256 `sha256`, `enabled` and required `expires-at`; no plaintext credentials)
  The complete security policy belongs to the existing Trading Query Secret/import source in the Lab;
  do not split competing mappings across ConfigMap and Secret. Spring Environment remains the
  resolution authority. HTTP startup rejects missing/invalid policy; updates require restart.
  See [the current Trading Query security contract](../../services/docs/trading-query/README.md#current-http-security-boundary)
  for private fixture provisioning, stateless route rules and verification boundaries.
The current `KubernetesQueryActiveProcessing` scales the singleton Trading Query
Deployment to zero, waits for normal Pod deletion through kubectl and
confirms zero desired replicas and no Trading Query Pods before and after releasing
one public FIX IOC.
It requires correlated matching,
critical-consumer and independently live Market Data observations
before restoring the original Trading Query deployment.

## Java Matching topology selection

The Java Risk, Gateway, and final Matching-event consumer boundaries use
`FIVE_PARTITIONS` for Local/test and `FIFTEEN_PARTITIONS` for Staging/Production
through the common Spring property
`simplematch.matching.topology-profile` (`SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE`).
A Local session must use the separately approved Local Market Reference Artifact;
incompatible historical artifacts fail startup validation.

The selected profile defines the expected Matching owner and both Kafka partition sets
(0 through 4 or 0 through 14). The duplicate `simplematch.kafka.partitions.*` properties
are retired; actual broker metadata must agree with the selected topology.
The verified Artifact determines each instrument's command
route and the matching trading-session barrier identity. Downstream transport checks enforce the
selected physical partition range while preserving the existing wire schema,
Event IDs, Kafka record keys, and existing consumer acknowledgment/progress semantics. Gateway
admission continues to depend on Matching, Trade Ledger, Account, and QuickFIX progress, not
Trading Query or Market Data. The five-owner Kafka/Kubernetes composition and live public FIX AC4 are
separate later-gate certifications; no deployment result is implied by this Java contract.

## Native Matching capacity

The C++ Matching executable uses `MATCHING_*` environment variables at startup. These variables
are not Spring configuration properties. `MATCHING_TOPOLOGY_PROFILE` is required:
`FIVE_PARTITIONS` with `MATCHING_ENVIRONMENT=local`, or `FIFTEEN_PARTITIONS`
with `staging` or `production`. The base selects five; external overlays select fifteen.

Each owner derives its Book count from the approved Artifact. The independent
capacity inputs are `MATCHING_INPUT_CAPACITY` (default 1,024),
`MATCHING_MAX_RESTING_ORDERS_PER_INSTRUMENT` (default 1,024 per Book side), and
`MATCHING_MAX_DISTINCT_COMMANDS` (default 1,000,000 Local; 10,000,000 external).
The immutable session ConfigMap provides optional overrides. Core Event, Output Ring
and pending publication capacities are derived from the assigned Books and complete
command output bound, including Close Barrier. No independent fixed book or
output/pending limit remains. The Native process validates topology, partition, Artifact,
Open Barrier, arithmetic and initialization before accepting input.

The Local overlay relaxes dedicated-CPU placement and reduces CPU/memory resources.
Staging and Production manifests are offline configuration targets, not deployed acceptance.
Memory limits constrain resources; they do not select business capacity or certify
production performance.

For a representative 400-book Core-only workload, filling both sides once requires
`400 × 2 × 1,024 + 1 = 819,201` distinct commands including Open Barrier.
The distinct-command limit counts command identities over the session, not the number
of currently resting orders. That optional fixture is not a fixed production book limit.

These capacities do not expire fingerprints automatically. Changes to retention or memory policy
must preserve Kafka replay, duplicate detection, publication-before-commit and atomic
output/next-offset commitment.
The [ADR-0023](../adr/0023-native-matching-lifecycle-and-kafka-recovery.md) target
retains stable partition transactional identity and terminal producer fencing; integrated
runtime acceptance remains pending.

The Native diagnostic SDK accepts `MATCHING_OTLP_TRACE_ENDPOINT` and
`MATCHING_OTLP_METRICS_ENDPOINT` as OTLP/HTTP URLs. A missing or empty value
disables that diagnostic path, not the authoritative runtime JSON or health
probes. Metrics use a two-second export interval, a one-second HTTP timeout
and one attempt. The standard Local Collector metrics wiring is pending
qualification under #322.

## Kubernetes

Each Spring service defaults to `optional:kubernetes:` through Config Data for local use. A
Kubernetes workload sets
`SIMPLEMATCH_KUBERNETES_CONFIG_IMPORT=kubernetes:` and
`SIMPLEMATCH_KUBERNETES_ENABLED=true`, so an unavailable required source fails startup instead of
being silently skipped. The configured sources are
`simplematch-platform-config`, `{service}-config`, and `{service}-secrets`. The client uses named
reads and least-privilege RBAC.

Each workload references its required `postgres_jdbc_url`, `postgres_user` and
`postgres_password` Secret keys through Spring Boot's standard datasource environment variables.
Secure overlays set the native PostgreSQL driver to `sslmode=verify-full` with the mounted CA;
provision JDBC URLs without overriding those settings.
Secrets are externally provisioned; no credential, token, or password is committed to this repository.
`deploy/k8s/base/apps/quickfix-gateway.yaml` is the reference RBAC shape, and
`deploy/k8s/base/platform.yaml`
contains only non-sensitive data.
The complete cross-service base/overlay contract and external Secret keys are documented in
[`deploy/k8s/README.md`](../../deploy/k8s/README.md#cross-service-base-and-overlays), with a local
rendering gate in [`:tests:kubernetes:manifestTest`](../verification/manifest-validation.md).

The Risk and Account Debezium connector templates resolve their database usernames and passwords
from Kafka Connect environment variables. Those environment variables must be injected from a
Kubernetes Secret, and the local production-like certification registers both owner-scoped
connectors before declaring the Java workloads ready.

### Market Data Local runtime

The dedicated Java 25 `market-data-service` application consumes the five retained
`matching.events` partitions directly and serves committed complete snapshots over
client-authenticated gRPC. It requires `SPRING_PROFILES_ACTIVE=local` and the
following values; startup fails closed if the source identity or credentials are
absent or inconsistent:

- `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`: authenticate as
  `market_data_runtime`, never the Flyway migrator or shared schema owner.
- `SIMPLEMATCH_MDS_KAFKA_BOOTSTRAP` and
  `SIMPLEMATCH_MDS_KAFKA_GROUP_ID`: retained Matching Kafka source and consumer
  group. A committed PostgreSQL next offset, not the group's offset, determines seek.
- `SIMPLEMATCH_MDS_GENERATION_ID`, `SIMPLEMATCH_TRADING_SESSION_ID`,
  `SIMPLEMATCH_TRADING_DAY`, `SIMPLEMATCH_MARKET_REFERENCE_SHA256`,
  `SIMPLEMATCH_ROUTING_ALGORITHM_VERSION`, and `SIMPLEMATCH_MATCHING_IMAGE_DIGEST`:
  immutable, operator-pinned generation and source identity. The SHA-256 and Matching
  digest are not interchangeable.
- `SIMPLEMATCH_MDS_GRPC_PORT`, `SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED=true`,
  `SIMPLEMATCH_GRPC_SECURITY_CERTIFICATE_PATH`,
  `SIMPLEMATCH_GRPC_SECURITY_PRIVATE_KEY_PATH`, and
  `SIMPLEMATCH_GRPC_SECURITY_TRUST_CERTIFICATE_PATH`: bounded mTLS listener and
  server/client-trust files. The certificate and key are mounted from a run-owned Secret.

`SIMPLEMATCH_OTEL_ENABLED` (default `false`) controls OpenTelemetry tracing export.
Actuator exposes `health,info,prometheus` on port `8080`. These settings do not govern source admission
or gRPC readiness.
See the [dedicated owner contract](../../services/market-data-service/README.md)
and [Local operation guide](../../services/docs/platform/market-data-service-local.md).

## Local CDC verification harness

The Testcontainers CDC test owns its worker configuration and registers the Risk and Account
connector documents under [`deploy/k8s/base/cdc/`](../../deploy/k8s/base/cdc/). It verifies a source checkpoint
before publication, then confirms it remains unchanged before the controlled crash.
Kubernetes deployment retains its own connector ConfigMaps and runtime configuration authority.

## Local Kubernetes verification lifecycle

`kubernetesMode` and its values are retired (no longer read by `tests/kubernetes/build.gradle.kts`).
Local Kubernetes verification entry points require the authorized `simplematch-local` cluster and create
fresh scenario-owned business state. They use the operator's
`~/.kube/simplematch-local` kubeconfig and explicit context without changing
either. Only the Hosted business runner owns a private disposable cluster.
Both refuse incompatible inventories; no state or incremental mode exists. See the
[persistent Local cluster](../verification/local-production-like-certification.md#persistent-local-cluster)
for ownership, prerequisites and cleanup.

Local and Hosted Kind cluster creation selects the native kube-proxy `nftables`
mode in [`deploy/kind/local-four-node.yaml`](../../deploy/kind/local-four-node.yaml).
This changes Service proxying only; kindnet and the Docker host firewall backend
remain unchanged. Existing Local clusters require an operator-authorized
ConfigMap update and kube-proxy rollout; the creation file alone does not change
their effective mode. See the [Kubernetes nftables compatibility guidance](https://kubernetes.io/docs/reference/networking/virtual-ips/#nftables-proxy-mode).

## Change Policy

Configuration is startup-only in staging and production. Apply a validated ConfigMap or Secret
change, then perform a controlled rolling restart. Do not enable automatic refresh for admission,
routing, session, or transport policy. Local and test changes take effect on process restart.

## Routing Policy

The offline artifact contract requires one immutable final
`market_reference.json` for each trading day and selected topology.
Historical source artifacts remain under `config/market-reference/approved/YYYY-MM-DD/`.
The current builder publishes the selected FINAL Local 5/400 JSON bytes under
`config/market-reference/approved/local/YYYY-MM-DD/`; historical human approval reports
are not runtime prerequisites.
The approved bytes are delivered through a dated immutable ConfigMap. Risk, Matching
and Trading Query validate the same mounted file at startup and derive its content identity.
See the [artifact contract](market-reference-artifact-contract.md) for the shared input.
Runtime startup properties select the mounted input; the artifact remains the immutable daily data
authority. The offline capability has no runtime publication topic, outbox, or lookup API.

The source-compatible v1 submission adapter is not registered as a production Spring service while
its wire contract lacks the venue and authoritative artifact route. The v2 artifact-backed
Admission path is the only production ingress; every accepted route persists its artifact identity,
routing algorithm version, and explicit partition. There is no nullable policy-identity compatibility
window in the current pre-release schema.
