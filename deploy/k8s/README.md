# Kubernetes Configuration

This README describes the repository's present overlays and legacy resources.
[ADR-0018](../../docs/adr/0018-single-five-owner-topology-and-unified-market-data.md)
defines the accepted five-owner Unified Market Data target. The target is not fully
implemented or certified. Do not interpret present legacy resources as its final design.
The 2026-12-02 owner amendment limits development, configuration and acceptance
to Local. Staging/Production sections describe deferred templates, not current
requirements or deployment authorization.

Spring services import `simplematch-platform-config`, their service ConfigMap, and their service
Secret through Spring Cloud Kubernetes Config Data. Apply the ConfigMaps before starting a workload.
Provision each `{service}-secrets`
Secret outside Git and grant its service account only `get` access to named ConfigMaps and Secrets.

For `staging` and `production`, each service Secret must contain the `postgres_dsn` key; no
ConfigMap may define the canonical `simplematch.postgres.dsn` property. The service's
`SIMPLEMATCH_POSTGRES_DSN` reference maps that Secret key to the canonical property. The
quickfix-gateway StatefulSet is the reference deployment: it enables the non-optional Kubernetes
Config Data import and uses the narrowly scoped RBAC manifest. The base selects the `local` Spring
profile. The `staging` and `production` overlays select their respective profiles. The Spring
`test` profile remains available for service tests.

The staging/production overlays include a retained Debezium Kafka Connect worker. The worker's
connector ConfigMaps contain only non-sensitive connector settings; the worker itself receives
PostgreSQL endpoints from `simplematch-kafka-connect-config` and all connector credentials from the
external `simplematch-kafka-connect-secrets` Secret. After a configuration change, roll the worker
and re-apply the connector definitions. Configuration reload is intentionally disabled.

## Cross-service base and overlays

`base/` contains the Java service Deployments for Account, Risk, Persistence, Market Data
Projection, Marketdata Streamer, and Query Service, plus the existing
QuickFIX/Matching resources, service-local ConfigMaps, read-only configuration RBAC, migration Jobs,
probes, and NetworkPolicy.
The three deployment overlays are `local`, `staging`, and `production`.

## Environment separation

`local` is the repository-owned environment used by the selected Local verification gate.
It uses locally built images with the `local` tag. The active Local manifest
contains Account, Risk, Persistence, Query, one Unified Market Data Deployment,
Flyway Runner, Matching and QuickFIX Gateway. The isolated #282 candidate
defines a distinct `simplematch/unified-market-data:local` Java 25 image
with dedicated runtime/migrator identities, client-authenticated gRPC and
operator-pinned source identity. It is **not yet deployed or certified**. The Local manifest
does **not** deploy the old Market Data Projection, Streamer, separate Market
Data Connect group or Redis. PostgreSQL and three Kafka brokers remain separate
Kubernetes workloads, not dependencies reached through the retired Compose bridge.

`staging` and `production` are deferred historical templates, not current verification environments. They use
separate registry names and digest placeholders, and retain placeholders for external PostgreSQL,
Kafka, OpenTelemetry, CIDR, and Secret values. Filling those values and publishing images is
outside the current Local completion boundary. Their future redesign must not
require preserving obsolete shared application code today.

### Canonical local kind cluster

The repository-managed local resilience lab is the reusable `simplematch-live` kind cluster. It has
one tainted control plane and three labeled workers with stable local-resilience slots. Create and
verify it explicitly before a resilience run:

```text
bash scripts/manage-simplematch-live.sh create
bash scripts/manage-simplematch-live.sh verify
```

The canonical `simplematch-live` lab is **not** the disposable cluster selected by
`verifyAll`. These examples are operator references, not authorization to create,
mutate, or delete it. First obtain explicit workstation-owner authorization and
verify Docker daemon, cluster/context identity and all other consumers.

`create` refuses to modify an existing cluster. `verify` checks the topology, worker labels, kind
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
./gradlew manifestCheck
```

The result cannot establish runtime recovery.
S5 retires the separate resilience snapshot validator and its exact-setting assertions.
See the [disposition](../../docs/plans/archive/shell-test-reduction-s5.md) for intentional verification losses.
The project also retired the extra static collection and its custom result envelope.

Runtime recovery uses focused diagnostics for a specific property.
The project retired the former `full-local` workload-by-fault scenario matrix.
A focused report supports only the recovery property that it observes.
It cannot establish broader resilience or production HA.

### Local workload completion

The former 38 GiB static resource budget was historical planning context and
its unused inventory file has been retired. The owner decision of
2026-12-09 retires static memory estimates and mandatory cgroup/RSS/OOM,
incarnation-attribution and JVM measurements. Kubernetes requests and limits
remain deployment configuration; no aggregate cap or memory-evidence gate
is imposed. Historical results are not changed or retroactively passed.

`manifestCheck` validates rendered schema and topology contracts. The
disposable `verifyKubernetes` run must complete actual workload readiness,
selected FIX/order and recovery assertions, and native Kind cleanup. Gate 4
(#267) still requires its complete five-owner/400-book load and applicable
business assertions on current source; no reduced workload substitutes for
that execution. Neither manifest validation nor a focused run establishes
complete Local or production certification.

The historical Market Data CDC slice added two dedicated Connect workers with
1 GiB requests and 2 GiB limits each. They are retired from current Local UMD.
Only the separate critical Risk/Account Connect group retains two Local workers.
Those historical declared totals were not measured peak consumption.

The earlier Local Streamer Flyway Job added a 1 GiB bootstrap request and
provisioned the `marketdata_streamer` schema. This Job is absent from the
current Local UMD manifest. Managed overlay rollout is not certified.

The ADR-0013 Market Data Connect/Projection procedure is retired. Local does
not register a Market Data Outbox connector or provision a second Market Data
Connect worker group. Unified Market Data consumes the final `matching.events`
source directly and persists source-backed progress in its own PostgreSQL
schema. A successful Local deployment still requires a source-aligned
startup and replay verification, not merely a valid manifest.

The Local overlay deploys exactly five Matching owners with 400 books per owner,
1,024 orders per side, 1,048,576 output slots, 819,201 pending publication slots and
a 1,000,000-command deduplication limit. Each Matching main container currently requests
1 GiB and retains its 2 GiB limit, pending a current-source deployed peak measurement.
The older 164.7 MiB startup RSS observation in
`out/verification/issue-202-p3-memory-assessment-02/` was taken without broker connectivity;
it cannot substantiate a connected Pod limit or the five-owner simultaneous maximum.

Requests reserve scheduling capacity; limits bound a container's permitted memory use.
Neither their sum nor an allocation-only observation proves simultaneous peak capacity for every Pod.
See the [Kubernetes resource model](https://v1-36.docs.kubernetes.io/docs/concepts/configuration/manage-resources-containers/).
The base and promotion templates retain the three-CPU Matching main-container resource contract.
Only staging and production give the entire Matching Pod Guaranteed QoS.

The retired Ruby calculator remains retired. The Java Local policy checks malformed memory
quantities, init-container overlap, workload replicas, declared rollout surge and actual
run-owned Pod limits. The live collector also checks node allocatable and observed requests.
Neither component turns requests into physical RSS measurements.

### Local production-like version contract

The executable local profile uses the explicit versions below.
Update version pins together with the upstream compatibility review and the local contract test.

| Component | Version | Repository source |
| --- | --- | --- |
| Gradle wrapper | 9.7.0 | `gradle/wrapper/gradle-wrapper.properties` |
| Spring Boot | 4.1.0 | `gradle/libs.versions.toml` |
| vcpkg | 2026.07.29 | `ci-native.yml`, `Dockerfile.matching` |
| Apache Kafka | 4.4.0 | `kafka-kraft.yaml` and local Compose profile |
| PostgreSQL | 18.4 | `postgresql.yaml` and local Compose/Flyway CI |
| Debezium Kafka Connect | 3.6.0.Final | `debezium-kafka-connect-local.yaml` and local Compose profile |
| Matching build base | Ubuntu 26.04 LTS | `Dockerfile.matching` |

For a Local Kafka upgrade with retained storage, keep the StatefulSet `OnDelete` strategy and
replace at most one broker/controller at a time. Require an active controller quorum and full ISR
restoration for every RF3 topic, including internal offsets partitions, before the next replacement.
Keep the original PVCs and do not reformat or finalize new metadata features as part of the binary
replacement. The 4.3.1 to 4.4.0 preserved-storage rolling upgrade was verified in an isolated lab;
this does not establish rollback compatibility after new storage formatting or feature finalization.

Whole-cluster shutdown is a separate operation, not rolling maintenance. In the three-member
combined-role lab, sequential shutdown lost quorum and the final node exceeded the 60-second
grace period on both 4.3.1 and 4.4.0. Concurrent shutdown on 4.4.0 avoided external SIGKILL in one
trial, but one Raft client still timed out internally. Do not treat either procedure as verified
fully graceful shutdown. Keep the current grace period; a longer timeout cannot restore a lost
quorum. Preserved-volume recovery passed in these isolated trials, not a Kubernetes lifecycle or
power-loss certification.

ADR-0018 selects five Matching owners. The current base, staging, and production templates
declare five StatefulSet replicas, retain hostname anti-affinity and the static CPU Manager
node selector, and request three CPUs per Matching container. The `local` overlay also
uses five owners but relaxes the dedicated-CPU placement and reduces CPU/memory resources.
These rendered configurations are not evidence of five-owner deployment or stress certification.

The historical resilience overlay used five replicated Java workloads,
two replicas per workload, hostname spreading and a `minAvailable: 1` PDB.
That is **not** the selected Local UMD application topology. Current Local
renders Query, Risk, Account, Persistence and Unified Market Data as separate
one-replica `Recreate` Deployments without their former PDBs. The manifest
tests check those effective resources after Kustomize rendering.

The Local QuickFIX owner retains its own Service, PVC and placement contract.
The earlier local-resilience Streamer placement and replacement tests are
historical. The current Local overlay retires `marketdata-streamer` and deploys
one Unified Market Data `Recreate` Pod instead. Same-owner FIX recovery has
separate verification evidence; rendered placement is not runtime recovery proof.

Render and validate them with:

```text
./gradlew manifestCheck
```

The local dependency contract is deliberately small. PostgreSQL is a node-local singleton on worker
slot 0 with one RWO PVC and a protective PDB; its worker loss is fail-closed until the required
storage returns. The former portable Redis workload is retired from current
Local. Kafka is a fixed three-member KRaft StatefulSet with one broker/controller per worker,
RF3/minimum ISR 2 topic durability, and a two-available PDB. These are local lab contracts, not
cross-node storage HA or production certification.

The dependency lifecycle seam is available without rerunning the full local runner:
`scripts/run-local-resilience-dependencies.sh --component postgresql|kafka --namespace NAME --namespace-run-id ID`

**This bare command defaults to `--fault-mode worker-stop`, which stops an
entire kind worker container and can disrupt workloads in other namespaces.**
The namespace run-id check does not constrain that blast radius. Worker-stop
requires separate explicit authorization from the cluster/worker owner and
proof of an exclusively owned, isolated worker. For a namespace-owned Pod fault,
specify `--fault-mode pod-restart` explicitly; its evidence does **not**
substitute for worker-loss certification. See the
[operator safety boundary](../../docs/operations/operation-manual.zh-TW.md#133-依賴生命週期-focused-diagnostic).

The dependency diagnostic prepares its Java report verifier before it creates markers or injects a fault.
Use the project's normal JDK and Gradle environment. Current reports use schema version 2.
See the [verifier instructions](../../tools/recovery-evidence-verifier/README.md) for acceptance rules and report scope.

The diagnostic consumes an existing lifecycle-labelled disposable namespace only after proving the exact run-id,
captures exact Pod/Node/PVC/PV and data identity, injects one bounded worker-stop (or Pod restart),
and writes a diagnostic-only report. Before fault injection it also requires a bounded stable window
with Ready `etcd`, `kube-controller-manager`, and `kube-scheduler`, unchanged restart counts,
and no recent control-plane lease/probe/failure event.
PostgreSQL must return with its original node-local PVC and the Flyway-owned
`risk_service.local_resilience_marker` row; this diagnostic marker is separate from the observer-owned
`risk_service.cdc_delivery_lag` health row. Kafka must retain its RF3 marker, two-broker availability
during the fault, and all three ISR after rejoin; during a PostgreSQL worker-stop, the diagnostic also
checks that no replacement Pod is assigned to another worker before the original worker returns.
Namespace, worker-container, cluster
identity, or data mismatches fail closed. PostgreSQL's diagnostic marker is deleted after the durable
row observation is captured; cleanup failure is itself a failed diagnostic.
This focused report supports only the recovery behavior it actually observes; it does not
establish a broader resilience, production-HA, or cross-node storage claim.

The local overlay also runs two Debezium Kafka Connect workers against the in-cluster Kafka and
PostgreSQL Services. The certification phase applies this Connect Deployment only after the Flyway
Jobs and Kafka topic-provisioning Job complete; a later phase applies the Java workloads, then
registers each retained service-owned connector (Risk and Account) through the Connect REST API and
records its `RUNNING` connector/task status before waiting for application workloads.
The former focused `scripts/run-local-connect-worker-loss.sh` diagnostic
**was retired by Issue #202 and has no current executable entry point**.
Its historical #156 verification deleted the task-owning worker Pod, required
task-id-preserving reassignment and baseline-aware Account CDC publication, and
preserved prerequisite, UID, transition, and exact Kafka-location evidence.
Those historical PASS reports do not establish current Kubernetes Connect
worker reassignment; the retained Java `verifyCdc` scenarios instead cover
broker, connector and worker-process failures without that Pod-reassignment proof.
Risk additionally owns a dedicated Kafka observer group: its source contract
persists exact Debezium `id` headers, requires committed offsets through the
selected `matching.commands` partition heads, and only then refreshes durable
admission lag. The earlier standalone Kubernetes Risk CDC observer diagnostic
checked lag transitions, Actuator freshness and zero-lag recovery, but it was
**retired by Issue #202**. The currently selected `RestingBuyKubernetesTest`
does pause/resume the Risk connector while proving held-command and business
delivery behavior; it does **not** replace the former deployed
`cdc_delivery_lag`/Actuator metric assertions. Those claims need separate
current-source deployed evidence before reporting a PASS. The current Local
lab uses its own plaintext/Secret-backed profile; staging and production
remain unverified external TLS/SASL promotion templates.

The base deliberately reuses the reviewed flat Matching and QuickFIX manifests. The renderer uses
`--load-restrictor LoadRestrictionsNone` for those repository-local files; it does not permit
arbitrary paths outside this repository. Staging and production replace every application and
migration image with a digest-pinned reference, require SASL/TLS for Kafka, require mTLS for the
Account/Risk gRPC pair, and add explicit external endpoint NetworkPolicy entries. The
`registry.example.invalid` image names and `203.0.113.0/24` documentation CIDRs are release
placeholders and must be replaced during environment promotion.

### External Secret contract

Secrets are provisioned outside Git. ConfigMaps contain endpoint names, topic names, pool policy,
and certificate paths only; they never contain a DSN, password, SASL value, or private key.

Each service Secret named `{service}-secrets` supplies `postgres_dsn` for its owner schema. Staging
and production values must use PostgreSQL TLS, for example a JDBC DSN with
`sslmode=verify-full` and `sslrootcert=/etc/simplematch/postgres-tls/ca.crt`. The secure overlay
mounts `simplematch-postgres-tls` with a required `ca.crt` at that path, so a missing CA fails pod
startup. The canonical `simplematch.postgres.dsn` property is supplied through
`SIMPLEMATCH_POSTGRES_DSN`; startup requires that effective property to exactly match the Secret's
`postgres_dsn` value, and no `spring.datasource.*` key is used.

`account-service-tls`, `risk-service-tls`, `marketdata-streamer-tls`, and `quickfix-gateway-tls`
contain `tls.crt`, `tls.key`, and `ca.crt`. The staging/production overlay enables mTLS and
requires all three paths. `simplematch-kafka-tls`
contains `ca.p12`; `simplematch-kafka-secrets` contains `sasl_jaas_config` and
`truststore_password`. `risk-service-secrets` additionally supplies `trading_day` and
`matching_image_digest`; `query-service-secrets` supplies `trading_day`.

`quickfix-gateway-http-tls` and `market-data-projection-http-tls` contain `tls.crt` and `tls.key`.
The secure overlay enables HTTPS for the authenticated operator endpoints and changes their
Kubernetes probes to HTTPS; the operator token remains required at the application boundary.
`simplematch-gateway-operations-secrets` supplies `operator_token` to the Gateway, while
`market-data-projection-secrets` supplies `rebuild_operator_token` to the projection reset
endpoint.

`simplematch-kafka-connect-secrets` supplies the two retained connector user/password pairs plus
`kafka_sasl_jaas_config` and `kafka_truststore_password`, and is required by the retained Debezium
worker. Each `{service}-owner-migration-secrets` supplies `FLYWAY_URL`
(a JDBC URL) and `FLYWAY_PASSWORD` for the named restricted migrator.
The image extends official Flyway 12.4.0 with the service SQL only.
Staging and production mount the required
`simplematch-postgres-tls` CA Secret into every Flyway Job at
`/etc/simplematch/postgres-tls`; the JDBC URL's `sslrootcert` must point to its `ca.crt`.
The external environment must pre-create the roles and owned schemas.
Each Job calls Flyway directly with its own schema and migration locations.
The service's native `afterMigrate.sql` callback grants the runtime permissions.
Local uses PostgreSQL 18.4 `psql` for role creation, publications and readiness;
neither provisioning nor migration executes a custom Java runner. Jobs are
intentionally one-shot: delete and recreate the named Job for a later migration release, and apply
migrations before rolling the Deployments.

The service accounts can read only their named ConfigMaps and service Secret through the included
Roles. NetworkPolicy permits same-namespace service traffic and DNS by default; staging and
production must replace the external IP placeholders with the approved PostgreSQL, Kafka,
and OpenTelemetry endpoint ranges before apply. The Deployment environment carries stable OTEL
service/resource identity; collector/agent installation remains an environment-owned prerequisite.

### Query cache retirement

Query reads and rebuilds PostgreSQL directly. Redis credentials, TLS mounts, endpoint
configuration and cache-only verification are no longer required. Retiring existing external
cache infrastructure or credentials is an operator-owned change, not part of manifest apply.

## Fixed Matching fleet

The current `LOCAL_5_400` manifests declare five Matching owners, each with at most 400
books. This source configuration is not evidence of deployed five-owner certification.

`matching-statefulset.yaml` defines five StatefulSet ordinals mapped directly to Kafka
partitions `0` through `4`. The workload obtains the ordinal from the StatefulSet
`apps.kubernetes.io/pod-index` label, so the target cluster must support that label. The native
runtime derives `matching-partition-%02d` from that ordinal and will process only after its own
Lease observation produces a valid `PartitionOwnershipPermit`.

Apply `matching-headless-service.yaml`, `matching-lease-rbac.yaml`, and
`matching-partition-leases.yaml` before the StatefulSet. The Role intentionally has no `create`
verb: all five Lease objects (`matching-partition-00` through `matching-partition-04`) are
pre-created, and a pod may only get, patch, or update their known
names. A holder identity contains the Pod UID, partition, and trading session. The workload renews
every two seconds, treats a renewal as uncertain immediately, and self-fences after five seconds of
unconfirmed renewal. A replacement waits for the old Lease to expire, acquires it, replays, and then
passes readiness; it never takes another ordinal's partition.

Each ordinal receives its own `matching-baseline` PVC using `ReadWriteOncePod`. The configured
`simplematch-rwo-pod` StorageClass must be backed by a compatible CSI driver. The baseline holds
only recovery coordinates; Kafka remains the authoritative command journal. The Matching main
container requests and limits three CPUs and the same memory value. Staging and production also
set equal requests and limits for the `runtime-status` sidecar. This gives the entire Matching Pod
Guaranteed QoS. The base remains Burstable because the sidecar has smaller requests than limits;
the local overlay is also Burstable. Nodes must carry the `simplematch.io/cpu-manager-static=true`
label only after CPU Manager static-policy certification.

### Matching capacity envelopes

The base owns the single `LOCAL_5_400` capacity contract. Local scheduling
changes resources but does not override Matching capacity.

| Orders per side per book | Output ring slots | Pending publications | Distinct commands |
| ---: | ---: | ---: | ---: |
| 1,024 | 1,048,576 | 819,201 | 1,000,000 |

The Local design goal fills both sides of 400 books once: `400 × 2 × 1024 + 1 = 819201`
distinct commands including the session barrier. There is no separate runtime
Standard or high-capacity profile.
The output ring must hold `book_count × 2 × orders_per_side + 2` slots, including the end marker.
The pending-publication limit must be at least `book_count × 2 × orders_per_side + 1`.
The historical Standard approved market-reference artifact is retained as immutable
first-day provenance only. The Local approved artifact uses five owners and a maximum
of 400 books per owner; a session pins one matching topology profile.

The staging and production entries are offline configuration templates, not supported
verification profiles. Native Core-only measurements do not establish deployed acceptance.

The current Local daily artifact is delivered exclusively through an OCI data image, whose
`market_reference.json` and external `market_reference.sha256` are mounted at
`/etc/simplematch/market-reference/market_reference.json` and
`/etc/simplematch/market-reference/market_reference.sha256`. Create the immutable session ConfigMap
from `matching-session-config.example.yaml` only after replacing its trading-day, session-ID,
Matching image-digest and approved artifact SHA-256 placeholders. The data image is built from validated
canonical bytes and is never changed during an open session. Risk and Matching must use the same
artifact checksum, trading day, and image digest before the Gateway can open.

The offline staging/production templates are outside this migration and
retain their shared base volume configuration; they are not certified
deployment paths or Local fallbacks.
The standard Local overlay and `overlays/risk-verifier-oci-artifact` share a
single native Kustomize component. The `emptyDir` is populated from `/payload`
in the same selected data image, independent of artifact size.
The applications and verifier retain their read-only mounts and startup validators.
The data image must provide `cp`, `cat` and `sha256sum`. The init container
requires the independently selected immutable session ConfigMap's artifact SHA,
compares the sidecar and verifies the copied bytes before the application starts.
The non-root init container declares equal 100m CPU and 64Mi memory requests
and limits; the Local Matching Pod remains Burstable. The committed digest is
a placeholder, not a deployable artifact. Select the approved image digest in
an operator-owned rendering before deployment. Local verification builds
`deploy/docker/market-reference-data.Dockerfile` from the validated raw files,
imports the run-selected image through native Kind, and substitutes the same
verification tag for all consumers. Mounted-byte acceptance remains part of
the single Fresh Local campaign.

`./gradlew manifestCheck` validates rendered schemas and basic workload probes
without a live cluster. See the [validation scope](../../docs/verification/manifest-validation.md). The normal recovery procedure is in
[Matching fleet recovery](../../services/docs/platform/matching-fleet-recovery.md).

The five-owner live check is `scripts/verify-matching-fleet-live.sh` and requires
real digest-pinned images or the exact selected Local image, current per-ordinal
Lease holders with process incarnations, and Bound ReadWriteOncePod PVCs.
Select `--allow-shared-node` for the three-worker Local cluster. This focused
check is not a substitute for the full Gate 4 stress verification. The complete Kafka, PostgreSQL, and external
QuickFIX sequence is recorded in
[Production Live Certification](../../docs/verification/local-production-like-certification.md).

The current complete-local selection is `./gradlew --no-daemon verifyAll`.
Its `verifyKubernetes` owner builds run-owned images and runs the selected
Kubernetes `resting-buy` scenario against disposable infrastructure.
The former Shell production-like aggregate and independent Compose phases retired
under Issue #202 S5 P5b. This selected scenario does not certify an external
production runtime. The historical investigation is in
[Historical local production-like Kubernetes workload startup investigation](../../docs/archive/local-production-like-kubernetes-workload-startup.md).
