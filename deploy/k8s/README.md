# Kubernetes Configuration

The topology is defined by [ADR-0022](../../docs/adr/0022-environment-topology-and-derived-capacity.md).
Local is the sole live acceptance environment; Staging/Production templates are offline targets,
not deployment authorization.

Spring services mount `simplematch-platform-config` and their service ConfigMap (plus optional
runtime security Secret) as read-only volumes and load them via `SPRING_CONFIG_ADDITIONAL_LOCATION`,
with `automountServiceAccountToken: false` so pods never query the Kubernetes API at runtime.
Apply ConfigMaps and Secrets before starting workloads.

Each service Secret supplies `postgres_jdbc_url`, `postgres_user` and `postgres_password`
through required `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME` and
`SPRING_DATASOURCE_PASSWORD` references. The base selects the `local` Spring profile;
the `staging` and `production` overlays select their respective profiles, while the Spring
`test` profile remains available for service tests.

The staging/production overlays include a retained Debezium Kafka Connect worker. The worker's
connector ConfigMaps contain only non-sensitive connector settings; the worker itself receives
PostgreSQL endpoints from `simplematch-kafka-connect-config` and all connector credentials from the
external `simplematch-kafka-connect-secrets` Secret. After a configuration change, roll the worker
and re-apply the connector definitions. Configuration reload is intentionally disabled.

## Cross-service base and overlays

`base/` contains Account, Risk, Trade Ledger, Trading Query and QuickFIX/Matching resources, service-local ConfigMaps, read-only configuration RBAC, migration Jobs, probes and NetworkPolicy.
The three deployment overlays are `local`, `staging`, and `production`.

## Environment separation

`local` uses Account, Risk, Trade Ledger, Trading Query, Market Data, Flyway Runner, Matching and QuickFIX Gateway. The Market Data image uses dedicated runtime/migrator identities, client-authenticated gRPC and pinned source identity. PostgreSQL and three Kafka brokers run as separate Kubernetes workloads. Local deployment and verification import locally built images tagged `local`.

`staging` and `production` are deferred templates, not current verification environments. They use
separate registry names and digest placeholders, and retain placeholders for external PostgreSQL,
Kafka, OpenTelemetry, CIDR, and Secret values. Filling those values and publishing images is
outside the current Local completion boundary. Their future redesign must not
require preserving obsolete shared application code today.

### Local Kind cluster

The current default is the operator-authorized persistent `simplematch-local`.
See the [native bootstrap and verification commands](../../docs/verification/local-production-like-certification.md#persistent-local-cluster).
Its topology and StorageClass are shared with Hosted private runs. Operators
serialize fixed-tag runs; unrelated clusters and namespaces need not be empty.
Direct image import requires no registry modification.

### Protected legacy canonical lab

The repository-managed local resilience lab is the reusable `simplematch-live` kind cluster. It has
one tainted control plane and three labeled workers with stable local-resilience slots. Create and
verify it explicitly before a resilience run:

```text
bash scripts/manage-simplematch-live.sh create
bash scripts/manage-simplematch-live.sh verify
```

The canonical `simplematch-live` lab is **not** the persistent Local cluster selected
by Local deployment verification. These examples are operator references, not authorization to create,
mutate, or delete it. First obtain explicit workstation-owner authorization and
verify Docker daemon, cluster/context identity and all other consumers.
Prefer the authorized Local verification cluster and serialize fixed-tag runs.
Ordinary Local and Hosted verification do not require an empty Kind inventory.
See the [Local lifecycle](../../docs/development/development-workflow.md#incremental-local-kubernetes-development).

`create` refuses any existing Kind cluster or a failed cluster observation before
cluster mutation. `verify` checks the topology, worker labels, kind
container mapping, StorageClass, and a disposable PVC/Pod probe that confirms the provisioned PV
contains node affinity. `delete` is reserved for a **separately authorized destructive**
rebuild or cutover after preserving evidence and checking the full blast radius.
The script verifies canonical cluster identity but cannot substitute for owner authorization:

```text
bash scripts/manage-simplematch-live.sh delete
```

Normal local resilience cleanup never deletes this reusable cluster. It deletes only the generated
run namespace and resources owned by that run.

Check Local rendered manifest schemas and basic probe policy with:

```text
./gradlew :tests:kubernetes:manifestTest
```

The result cannot establish runtime recovery.

Runtime recovery uses focused diagnostics for a specific property.
A focused report supports only the recovery property that it observes.
It cannot establish broader resilience or production HA.

### Local workload completion

Kubernetes requests and limits remain deployment configuration; no aggregate cap or mandatory memory-evidence gate is imposed.

`:tests:kubernetes:manifestTest` validates rendered schema and topology contracts. The
run-owned `:tests:kubernetes:kubernetesTest` scenario must complete actual workload readiness,
selected FIX/order and recovery assertions, and exact run-owned cleanup. Use the applicable
L0–L3 acceptance policy for the approved five-owner representative workload.

Only the critical Risk/Account Connect group runs two Local workers. Local does not register a Market Data Outbox connector or provision a second Market Data
Connect worker group. Market Data consumes the final `matching.events`
source directly and persists source-backed progress in its own PostgreSQL
schema. A successful Local deployment still requires a source-aligned
startup and replay verification, not merely a valid manifest.

The Local overlay declares five Matching owners with assigned Book counts and dependent
buffers derived at startup, default 1,024 resting orders per side and a 1,000,000-command
deduplication limit. Each Matching main container currently requests
1 GiB and retains its 2 GiB limit.

Requests reserve scheduling capacity; limits bound a container's permitted memory use.
Neither their sum nor an allocation-only observation proves simultaneous peak capacity for every Pod.
See the [Kubernetes resource model](https://v1-36.docs.kubernetes.io/docs/concepts/configuration/manage-resources-containers/).
The base and promotion templates retain the three-CPU Matching main-container resource contract.
Only staging and production give the entire Matching Pod Guaranteed QoS.

### Local production-like version contract

The executable local profile uses the explicit versions below.
Update version pins together with the upstream compatibility review and the local contract test.

| Component | Version | Repository source |
| --- | --- | --- |
| Gradle wrapper | 9.7.0 | `gradle/wrapper/gradle-wrapper.properties` |
| Spring Boot | 4.2.1 | `gradle/libs.versions.toml` |
| vcpkg | 2026.07.29 | `ci-native.yml`, `Dockerfile.matching` |
| Apache Kafka | 4.4.0 | `kafka-kraft.yaml` and CDC Testcontainers fixtures |
| PostgreSQL | 18.4 | `postgresql.yaml` and Java Verification database checks |
| Debezium Kafka Connect | 3.6.0.Final | `debezium-kafka-connect-local.yaml` and CDC Testcontainers fixtures |
| Matching build base | Ubuntu 26.04 LTS | `Dockerfile.matching` |

For a Local Kafka upgrade with retained storage, keep the StatefulSet `OnDelete` strategy and
replace at most one broker/controller at a time. Require an active controller quorum and full ISR
restoration for every RF3 topic, including internal offsets partitions, before the next replacement.
Keep the original PVCs and do not reformat or finalize new metadata features as part of the binary
replacement. Whole-cluster shutdown is separate from rolling maintenance; avoid assuming sequential shutdown preserves quorum. The current termination grace period cannot establish quorum or graceful recovery on its own.

ADR-0022 selects five Local and fifteen Staging/Production Matching owners.
The external templates declare fifteen StatefulSet replicas, retain hostname anti-affinity and the static CPU Manager
node selector, and request three CPUs per Matching container. The `local` overlay also
uses five owners but relaxes the dedicated-CPU placement and reduces CPU/memory resources.
These rendered configurations are not evidence of live deployment or stress certification.

Local renders Trading Query, Risk, Account, Trade Ledger and Market Data as separate one-replica `Recreate` Deployments without app PDBs.

The Local QuickFIX owner retains its own Service, PVC and placement contract. Runtime recovery requires actual behavior at its owning verification seam.

Render and validate them with:

```text
./gradlew :tests:kubernetes:manifestTest
```

The local dependency contract is deliberately small. PostgreSQL is a node-local singleton on worker
slot 0 with one RWO PVC and a protective PDB; its worker loss is fail-closed until the required
storage returns. Kafka is a fixed three-member KRaft StatefulSet with one broker/controller per worker,
RF3/minimum ISR 2 topic durability, and a two-available PDB. These are local lab contracts, not
cross-node storage HA or production certification.

PostgreSQL and Kafka recovery verification uses the current owning native tests and
business assertions. See [CDC verification](../../docs/verification/cdc-publication-verification.md)
for component-level recovery and the [Local certification runbook](../../docs/verification/local-production-like-certification.md)
for deployed acceptance. A process or Pod restart does not establish worker-loss or cross-node
storage recovery.

The local overlay also runs two Debezium Kafka Connect workers against the in-cluster Kafka and
PostgreSQL Services. The certification phase applies this Connect Deployment only after the Flyway
Jobs and Kafka topic-provisioning Job complete; a later phase applies the Java workloads, then
registers each retained service-owned connector (Risk and Account) through the Connect REST API and
records its `RUNNING` connector/task status before waiting for application workloads.
The topic Job is idempotent and never initializes or resets consumer-group offsets.
The separate fresh-session operation below precedes Open Barriers and journal writers.
The Java `verifyOutboxPublicationAndRecovery` scenarios exercise broker, connector and worker-process failures; Kubernetes Pod reassignment is a distinct property.
Risk additionally owns a dedicated Kafka observer group: its source contract
persists exact Debezium `id` headers, requires committed offsets through the
selected `matching.commands` partition heads, and only then refreshes durable
admission lag. `BackendAcceptanceKubernetesTest` pauses/resumes the Risk connector and proves held-command and business delivery behavior, not standalone deployed metric correctness. The Local profile uses its own plaintext/Secret-backed settings; external TLS/SASL promotion is separate.

The base deliberately reuses the reviewed flat Matching and QuickFIX manifests. The renderer uses
`--load-restrictor LoadRestrictionsNone` for those repository-local files; it does not permit
arbitrary paths outside this repository. Staging and production replace every application and
migration image with a digest-pinned reference, require SASL/TLS for Kafka, require mTLS for the
Account/Risk gRPC pair, and add explicit external endpoint NetworkPolicy entries. The
`registry.example.invalid` image names and `203.0.113.0/24` documentation CIDRs are release
placeholders and must be replaced during environment promotion.

### External Secret contract

Secrets are provisioned outside Git. ConfigMaps contain endpoint names, topic names, pool policy,
and certificate paths only; they never contain database credentials, passwords, SASL values, or private keys.

Each service Secret named `{service}-secrets` supplies the runtime JDBC URL and restricted login.
Staging and production set native PostgreSQL driver properties
`sslmode=verify-full` and `sslrootcert=/etc/simplematch/postgres-tls/ca.crt`.
Provision JDBC URLs without overriding these TLS properties. The secure overlay
mounts `simplematch-postgres-tls` with a required `ca.crt` at that path, so a missing CA fails pod
startup. Flyway and CDC use independently provisioned roles and credentials.

`account-service-tls`, `risk-service-tls`, and `quickfix-gateway-tls`
contain `tls.crt`, `tls.key`, and `ca.crt`. The staging/production overlay enables mTLS and
requires all three paths. `simplematch-kafka-tls`
contains `ca.p12`; `simplematch-kafka-secrets` contains `sasl_jaas_config` and
`truststore_password`. `risk-service-secrets` additionally supplies `trading_day` and
`matching_image_digest`; `trading-query-secrets` supplies `trading_day`.

`quickfix-gateway-http-tls` contains `tls.crt` and `tls.key`.
The secure overlay enables HTTPS for the authenticated operator endpoints and changes their
Kubernetes probes to HTTPS; the operator token remains required at the application boundary.
`simplematch-gateway-operations-secrets` supplies `operator_token` to the Gateway.

`simplematch-kafka-connect-secrets` supplies the two retained connector user/password pairs plus
`kafka_sasl_jaas_config` and `kafka_truststore_password`, and is required by the retained Debezium
worker. Each `{service}-owner-migration-secrets` supplies `FLYWAY_URL`
(a JDBC URL) and `FLYWAY_PASSWORD` for the named restricted migrator.
Jobs reference only these two keys, not the entire Secret environment.
Flyway supplies its native defaults for validation, automatic baseline and clean.
The image extends official Flyway 12.4.0 with the service SQL only.
Staging and production mount the required
`simplematch-postgres-tls` CA Secret into every Flyway Job at
`/etc/simplematch/postgres-tls`; the JDBC URL's `sslrootcert` must point to its `ca.crt`.
The external environment must pre-create the roles and owned schemas.
Each Job calls Flyway directly with its own schema and migration locations.
Each service's V1 migration grants the runtime permissions.
Local uses PostgreSQL 18.4 `psql` for role creation, publications and readiness;
neither provisioning nor migration executes a custom Java runner. Jobs are
intentionally one-shot: delete and recreate the named Job for a later migration release, and apply
migrations before rolling the Deployments.

Pods disable Kubernetes API token mounting (`automountServiceAccountToken: false`) and read only
their mounted ConfigMaps and Secrets. NetworkPolicy permits same-namespace service traffic and DNS by default; staging and
production must replace the external IP placeholders with the approved PostgreSQL, Kafka,
and OpenTelemetry endpoint ranges before apply. The Deployment environment carries stable OTEL
service/resource identity; collector/agent installation remains an environment-owned prerequisite.

### Trading Query cache retirement

Trading Query reads PostgreSQL directly. Redis credentials, TLS mounts, endpoint
configuration and cache-only verification are no longer required. Retiring existing external
cache infrastructure or credentials is an operator-owned change, not part of manifest apply.

## Fixed Matching fleet

Local declares five Matching owners; Staging and Production declare fifteen.
These offline configurations are not evidence of deployed certification.

`matching-statefulset.yaml` defines the Local five-owner baseline. External overlays
extend the StatefulSet to fifteen owners. Each ordinal maps directly to its
Kafka partition, with both Matching topics requiring the same selected count.
The workload obtains the ordinal from the StatefulSet
`apps.kubernetes.io/pod-index` label, so the target cluster must support that label.

Under [ADR-0023](../../docs/adr/0023-native-matching-lifecycle-and-kafka-recovery.md),
the target uses the selected overlay's headless Service and StatefulSet with normal
Kubelet process replacement. Matching requires no Lease, ownership Role/RoleBinding
or Kubernetes API token. Manual assignment is fixed; no owner takes another ordinal's
partition. Kafka transaction initialization resolves predecessor transactions and
the stable per-partition transactional ID fences producers. Never force takeover while
predecessor termination is unknown. Recovery and business readiness must succeed
before admission; healthy incarnation replacement alone does not revoke OPEN.
Lifecycle and complete Local deployment acceptance remain pending.

Matching has no recovery PVC. Kafka retained commands and stable committed-next offset C
are the recovery authority. For C > 0, verify the Open Barrier at offset zero and replay
[0,C) without publishing historical outputs, then seek to C. An explicitly initialized
C = 0 awaits the Open Barrier. Preserve Kafka, PostgreSQL and other required durable volumes.
This is a fresh owned deployment contract, not an in-place migration of an existing StatefulSet
claim template or authorization to delete existing claims. The Matching main
container requests and limits three CPUs and the same memory value. Staging and production also
set equal requests and limits for the `runtime-status` sidecar. This gives the entire Matching Pod
Guaranteed QoS. The base remains Burstable because the sidecar has smaller requests than limits;
the local overlay is also Burstable. Nodes must carry the `simplematch.io/cpu-manager-static=true`
label only after CPU Manager static-policy certification.

### Matching capacity envelopes

The immutable session ConfigMap may specify independent policy overrides:

| Input | Key | Local default | Staging/Production default |
| --- | --- | ---: | ---: |
| Input ring slots | `input_capacity` | 1,024 | 1,024 |
| Resting orders per book side | `maximum_resting_orders_per_side` | 1,024 | 1,024 |
| Distinct commands per owner | `maximum_distinct_commands` | 1,000,000 | 10,000,000 |

Omitted keys select the Native defaults. The session must retain its configuration
throughout recovery; never replace or recreate it to change a running session's policy.
Matching derives Book count from the approved Artifact and dependent output and publication
capacity at startup. The Kubernetes memory limit does not define business capacity.
No fixed 400/150 book limits or independently configured output/pending capacities are required.

The Staging and Production templates are offline configuration targets, not Local verification
profiles. Their operators must provision both Matching topics with exactly fifteen partitions,
configure actual broker connectivity and security, and supply the approved session inputs.
No external broker provisioning, live recovery or capacity certification is claimed.

### Fresh-session Matching offsets

The fixed group is `matching-partition-consumer`; each selected command partition
has its own durable next offset. Configure `offsets.retention.minutes=129600` on
every broker, retain the 30-day journal policy, and inspect actual effective settings
with `kafka-configs.sh --describe --all --entity-type brokers --entity-name <id>`.

For an explicitly approved first fresh session, use native Kafka administration
from an operator-authorized endpoint (with the approved `--command-config` for
authenticated external brokers). Before writing any offset, establish exclusive
provisioning ownership, keep Matching, Risk, Connect and other journal writers
stopped, and confirm the newly created business topic generations. Record their
native topic IDs, check the exact selected topology (five Local or fifteen external),
and require earliest and latest offsets of zero on every business partition.
An idempotent topic provisioning success alone does not authorize initialization.
In particular, the existing group must be absent from the native consumer-group
listing; if it exists, even with zero offsets, stop and investigate rather than reset.

The following native commands illustrate the initial operation. Set `BOOTSTRAP`
to the approved endpoint and supply the required authentication options when applicable:

```bash
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic matching.commands
kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP" --topic matching.commands --time -2
kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP" --topic matching.commands --time -1
# Repeat describe/earliest/latest for matching.events and account.lifecycle.
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --list
# Only after the fresh-generation, complete empty-source and absent-group checks:
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
  --group matching-partition-consumer --topic matching.commands \
  --reset-offsets --to-offset 0 --execute
kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
  --group matching-partition-consumer --describe --offsets
kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic matching.commands
```

Require actual readback of a committed zero (not an absent offset) for every selected
partition, no other group positions, unchanged topic ID and topology, and no
intervening writers. An error, partial initialization,
or uncertain result blocks startup; do not rerun the mutation or delete the group
to make verification pass. The Local verification deployment invokes the same
native mutation only inside its newly owned empty namespace and uses the existing
stable Kafka Admin observer for complete committed-position readback before the
Open Barrier fixture. Explicit zero alone is not readiness.

Ordinary deployment, restart and replay must never execute the offset initialization
command. Daily fixed-name source rotation remains owned by #382 and #383, after
the #381/#408 finalization and history requirements. Its fresh-generation and old-group
retirement prerequisites must be established before this native operation can be reused.
#400 replaces the Open Barrier fixture with Risk Outbox publication; offset initialization
must precede that publication and Matching startup, without waiting on Risk, CDC or Matching.

### Daily Market Reference

Publish the builder's validated daily JSON as an immutable ConfigMap named
`matching-daily-artifact-YYYY-MM-DD` in the selected namespace. For manual deployment,
use the authorized context and namespace, and set `DAY` and `ARTIFACT` to the
selected trading day and absolute JSON path:

```bash
set -o pipefail
kubectl --context "$CONTEXT" -n "$NAMESPACE" create configmap "matching-daily-artifact-$DAY" \
  --from-file="market_reference.json=$ARTIFACT" --dry-run=client -o yaml |
  kubectl patch --local -f - --type=merge -p '{"immutable":true}' -o yaml |
  kubectl --context "$CONTEXT" -n "$NAMESPACE" create -f -
```

Create only; never replace or delete and recreate a published day. Do not use
client-side apply for the artifact: its last-applied annotation can exceed the
annotation limit even when the data fits the native 1 MiB ConfigMap limit.
Oversized data fails publication. Retain the object throughout the recovery lifetime.

In the operator-owned Kustomize rendering, set the `market-reference` volume's
`configMap.name` to this exact dated name for Matching, Risk, Market Data Service and the Risk
verifier Job. The base name `matching-daily-artifact` is a rendering placeholder.
Local verification creates the dated object and binds these references before
workloads start. All consumers mount
`/etc/simplematch/market-reference/market_reference.json` read-only and derive the
snapshot hash from the mounted bytes.
Create the immutable session ConfigMap from `matching-session-config.example.yaml`
with the trading day, session ID, Matching image digest and any capacity overrides. Preserve the
Open Barrier and MDS source snapshot identities. Gateway admission still requires
agreement on session, snapshot and image identity.
Mounted-byte acceptance requires actual source-bound deployment evidence.

`./gradlew :tests:kubernetes:manifestTest` validates rendered schemas and basic workload probes
without a live cluster. See the [validation scope](../../docs/verification/manifest-validation.md). The normal recovery procedure is in
[Matching fleet recovery](../../services/docs/platform/matching-fleet-recovery.md).

Use native StatefulSet rollout status for readiness and the existing five-owner
business acceptance for partition processing, unchanged fleet identity and
recovery. Manifest validation retains the required storage and topology policy.
The complete Kafka, PostgreSQL, and external
QuickFIX sequence is recorded in
[Production Live Certification](../../docs/verification/local-production-like-certification.md).

For the complete core backend, use `./gradlew --no-configuration-cache :tests:kubernetes:kubernetesTest`.
The `:tests:kubernetes:kubernetesTest` owner builds the required images and runs the selected
Kubernetes `backend-acceptance` scenario in an isolated run-owned namespace on the authorized
Local cluster. This scenario does not certify an external production runtime.
