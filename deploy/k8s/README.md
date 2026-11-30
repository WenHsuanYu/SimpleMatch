# Kubernetes Configuration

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

`local` is the executable repository-owned environment. It uses locally built images with the
`local` tag and is the deployment surface used by the local production-like certification gate.
The local image set currently includes Account, Risk, Persistence, Market Data Projection,
Marketdata Streamer, Query Service, Flyway Runner, Matching, and QuickFIX
Gateway. PostgreSQL, Redis, and Kafka are separate Kubernetes workloads in the local overlay; they
are not reached through the retired Compose bridge.

`staging` and `production` are promotion templates, not local verification environments. They use
separate registry names and digest placeholders, and retain placeholders for external PostgreSQL,
Kafka, Redis, OpenTelemetry, CIDR, and Secret values. Filling those values and publishing images is
outside the current local completion boundary.

### Canonical local kind cluster

The repository-managed local resilience lab is the reusable `simplematch-live` kind cluster. It has
one tainted control plane and three labeled workers with stable local-resilience slots. Create and
verify it explicitly before a resilience run:

```text
bash scripts/manage-simplematch-live.sh create
bash scripts/manage-simplematch-live.sh verify
```

`create` refuses to modify an existing cluster. `verify` checks the topology, worker labels, kind
container mapping, StorageClass, and a disposable PVC/Pod probe that confirms the provisioned PV
contains node affinity. `delete` is reserved for an explicit rebuild or cutover operation and
verifies the canonical cluster identity before deleting it:

```text
bash scripts/manage-simplematch-live.sh delete
```

Normal local resilience cleanup never deletes this reusable cluster. It deletes only the generated
run namespace and resources owned by that run.

Check rendered manifest schemas and basic probe policy with:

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

### Local host memory budget

All three kind workers share the Docker daemon's memory pool. The 38 GiB reference in
`overlays/local/resource-budget.json` is a planning value, not a current measurement.
The former Ruby resource-budget calculator and its standalone contract test are retired.
They no longer check a rendered manifest against a host-memory threshold. Check current
resource declarations with `./gradlew manifestCheck`. Verify runtime behavior with the
selected `verifyKubernetes` scenario. Neither check certifies total host capacity.
Host swap is not additional Docker guest RAM.

The current local overlay has these declared memory stages:

| Profile | Steady requests | Platform plus bootstrap Jobs | Declared stage peak |
| --- | ---: | ---: | ---: |
| `full` | 28.7421875 GiB | 11.25 GiB | 28.7421875 GiB |
| `matching-fleet-only` | 19.2421875 GiB | 4.25 GiB | 19.2421875 GiB |
| `risk-command` | 8 GiB | 6.125 GiB | 8 GiB |
| `resting-buy` | 26.3671875 GiB | 9.125 GiB | 26.3671875 GiB |

Jobs complete before business workloads start. Adding all Jobs to the steady set produces a
conservative review envelope, not the actual startup peak. The profiles remain partial scopes;
only execution of every retained requirement can establish a complete-local result.

The Market Data CDC slice adds two dedicated Connect workers with 1 GiB requests and 2 GiB
limits each, leaving the critical-only profile unchanged. These declared totals are not
measured peak consumption. The Market Data resource envelope and protection policy are
separate acceptance work under #252.

The Local Streamer Flyway Job adds a 1 GiB bootstrap request to the full and resting-buy
profiles. It completes before Streamer startup and does not change steady requests or the
risk-command profile. The run-owned Local Streamer service configuration supplies its DSN
for the independent `marketdata_streamer` schema. Managed overlay rollout is not certified.

The supported fresh Local startup is phased. Complete PostgreSQL migrations and Kafka topic
provisioning, start the two `market-data-connect` workers, and register
`market-data-projection-outbox` on that cluster only. The connector uses `snapshot.mode=no_data`;
the fresh procedure requires an empty outbox and no previous slot or publication. The run-owned
deployment tool requires an active pgoutput slot with non-null restart and confirmed-flush LSNs,
the expected single-table publication, and a streaming replication connection before creating
the projection Deployment. Start critical trading workloads independently of this Market Data
gate. Applying every Local resource simultaneously does not establish this startup contract.

The dedicated worker group is `simplematch-market-data-connect-local`, with its own compacted
`simplematch-market-data-connect-{configs,offsets,status}` topics (1, 25 and 3 partitions,
respectively). The producer uses acks=all, idempotence and one in-flight request per connection;
this conservative Local configuration is not a measured throughput limit or fault-recovery proof.
The Local Compose profiles supply two corresponding workers; registration and capture validation
must precede starting any external projection process. Do not use fresh initialization to recover
an existing lost slot or WAL.

Each Matching main container requests 1 GiB and retains its 2 GiB limit. Fifteen main containers
therefore request 15 GiB; status sidecars add 120 MiB. Local inherits 1,024 orders per side per book
and 524,288 output/pending slots from the base, with a 500,000-command deduplication cap.
The fifteen owners and ownership fencing remain unchanged.
This local reservation candidate follows the owner's resource assessment: the current native
runtime initialized the largest approved partition, including its rings and Kafka adapters, at
about 164.7 MiB peak RSS. That observation stopped at unavailable-broker startup and does not prove
connected Pod or transaction behavior. Live verification must still validate the functional workload.
See `out/verification/issue-202-p3-memory-assessment-02/` for the local observation and its limits.

Requests reserve scheduling capacity; limits bound a container's permitted memory use.
Neither their sum nor an allocation-only observation proves simultaneous peak capacity for every Pod.
See the [Kubernetes resource model](https://v1-36.docs.kubernetes.io/docs/concepts/configuration/manage-resources-containers/).
The base and promotion templates retain the three-CPU Matching main-container resource contract.
Only staging and production give the entire Matching Pod Guaranteed QoS.

The retired calculator checked phase sums, malformed quantities, and init-container peaks.
Those standalone calculations no longer have an executable test owner. The live scenario
still checks its selected workload behavior and its own resource constraints. This does
not replace the retired host-capacity calculation.

### Local production-like version contract

The executable local profile uses the explicit versions below. The baseline was reviewed on
2026-08-12; the Redis pin was updated on 2026-10-28 to match the
[Redis 8.10.3 release](https://github.com/redis/redis/releases/tag/8.10.3) and its
[official Alpine image](https://github.com/docker-library/official-images/blob/master/library/redis).
Update version pins together with the upstream compatibility review and the local contract test.

| Component | Version | Repository source |
| --- | --- | --- |
| Gradle wrapper | 9.7.0 | `gradle/wrapper/gradle-wrapper.properties` |
| Spring Boot | 4.1.0 | `gradle/libs.versions.toml` |
| vcpkg | 2026.07.29 | `ci-native.yml`, `Dockerfile.matching` |
| Apache Kafka | 4.4.0 | `kafka-kraft.yaml` and local Compose profile |
| PostgreSQL | 18.4 | `postgresql.yaml` and local Compose/Flyway CI |
| Redis | 8.10.3-alpine | `redis.yaml` and local Compose profile |
| Debezium Kafka Connect | 3.6.0.Final | `debezium-kafka-connect-local.yaml` and local Compose profile |
| Matching build base | Ubuntu 26.04 LTS | `Dockerfile.matching` |

The local Kustomize patch intentionally removes physical-node anti-affinity and lowers Matching
resource requests so fifteen logical owners can run on a disposable kind node. The base, staging,
and production manifests retain the strict three-CPU, fifteen-node production contract.

The five replicated Java workloads in the local resilience overlay use the same placement contract:
two replicas on the `local-resilience` worker pool, hostname spreading with `maxSkew: 1` and
`DoNotSchedule`, a `minAvailable: 1` PDB, and explicit 30-second `NoExecute` tolerations for the
portable-workload, `not-ready`, and `unreachable` taints. The shared contract validator checks these
fields after Kustomize rendering so a patch that only looks correct in source cannot pass by itself.

The local overlay keeps QuickFIX as one owner on worker slot 1, with its owner-specific Service,
`minAvailable: 1` PDB, and node-local RWO PVC. `marketdata-streamer` remains one `Recreate` owner,
but selects the whole local-resilience pool and tolerates the portable-workload taint so a replacement
can use another worker. The rendered validator checks only these ownership and placement signals;
same-owner FIX recovery is tracked separately in #164. Streamer worker-loss certification is no
longer a project completion gate; the static ownership contract remains valid without a second
manifest mirror.

Render and validate them with:

```text
./gradlew manifestCheck
```

The local dependency contract is deliberately small. PostgreSQL is a node-local singleton on worker
slot 0 with one RWO PVC and a protective PDB; its worker loss is fail-closed until the required
storage returns. Redis is a portable disposable cache with no PDB and a 30-second portable-workload
toleration plus explicit 30-second tolerations for Kubernetes' `not-ready` and `unreachable`
`NoExecute` taints. Kafka is a fixed three-member KRaft StatefulSet with one broker/controller per worker,
RF3/minimum ISR 2 topic durability, and a two-available PDB. These are local lab contracts, not
cross-node storage HA or production certification.

The dependency lifecycle seam is available without rerunning the full local runner:
`scripts/run-local-resilience-dependencies.sh --component postgresql|redis|kafka --namespace NAME --namespace-run-id ID`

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
Redis is expected
to be rebuildable because its `emptyDir` state is disposable. Namespace, worker-container, cluster
identity, or data mismatches fail closed. PostgreSQL's diagnostic marker is deleted after the durable
row observation is captured; cleanup failure is itself a failed diagnostic. A Redis worker-stop report
waits for the node-controller
taint path and allows up to 150 seconds for a new Ready Pod on a different worker; this focused report supports only the Redis recovery behavior it actually observes; it does not
establish a broader resilience, production-HA, or cross-node storage claim.

The local overlay also runs two Debezium Kafka Connect workers against the in-cluster Kafka and
PostgreSQL Services. The certification phase applies this Connect Deployment only after the Flyway
Jobs and Kafka topic-provisioning Job complete; a later phase applies the Java workloads, then
registers each retained service-owned connector (Risk and Account) through the Connect REST API and
records its `RUNNING` connector/task status before waiting for application workloads. The focused
`scripts/run-local-connect-worker-loss.sh` diagnostic can delete the task-owning worker Pod and
requires a task-id-preserving reassignment plus baseline-aware Account CDC evidence; it never
re-applies the deployment or deletes the cluster.
Its PASS report links prerequisite snapshots, the UID delete precondition,
the transition record, and the exact Kafka publication location; report
booleans are not accepted without those artifacts.
Risk additionally runs a dedicated Kafka observer group: it persists exact Debezium `id` headers,
proves committed offsets reached every current `matching.commands` partition head, and only then
refreshes the durable admission-lag row. The full Kubernetes gate pauses the Risk connector,
proves a pending outbox row raises the durable lag and Actuator gauges, resumes the connector, and
checks exact observation plus zero-lag recovery. This is a local plaintext/Secret-backed lab
profile; staging and production keep the separate TLS/SASL template.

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
worker. `simplematch-flyway-secrets` supplies the TLS-enabled
`postgres_dsn` consumed by the external
`simplematch/flyway-runner` image. Staging and production mount the required
`simplematch-postgres-tls` CA Secret into every Flyway Job at
`/etc/simplematch/postgres-tls`; the DSN's `sslrootcert` must point to its `ca.crt`. Each Job passes
one service ID and schema to that runner, so Flyway history remains service-local. Jobs are
intentionally one-shot: delete and recreate the named Job for a later migration release, and apply
migrations before rolling the Deployments.

The service accounts can read only their named ConfigMaps and service Secret through the included
Roles. NetworkPolicy permits same-namespace service traffic and DNS by default; staging and
production must replace the external IP placeholders with the approved PostgreSQL, Kafka, Redis,
and OpenTelemetry endpoint ranges before apply. The Deployment environment carries stable OTEL
service/resource identity; collector/agent installation remains an environment-owned prerequisite.

### Query Redis transport and ACL contract

Managed Query caching requires `redis_username` and `redis_password` in `query-service-secrets`
and a `ca.crt` PEM CA bundle in the required `query-service-redis-tls` Secret. The client verifies
the certificate chain and the configured DNS hostname; there is no insecure verification mode.
Query refuses an enabled plaintext cache in staging/production and rejects missing credentials,
the Redis `default` identity, and credentials on plaintext connections. Local/test lab settings and
the market-data projection's existing shared Redis endpoint are independent of these Query inputs.

The managed templates select `query-redis.{environment}.example.invalid:6380` and a Query-only
`203.0.113.14/32` egress placeholder. Replace both with the approved TLS endpoint and its restricted
network range before promotion. Configure the server's plaintext port off and default user off;
provision a dedicated Query ACL identity with only this namespace and command allowlist:

```text
user query-cache on #<externally-provisioned-password-sha256> ~query:v2:tls:* -@all +hello +ping +client|setinfo +get +set +del +scan
```

Apply that policy through the provider's ACL mechanism and deliver the matching password through
the Secret; do not commit credentials. `HELLO`, `PING`, and `CLIENT SETINFO` support the Lettuce
handshake. Administrative commands, `KEYS`, other databases, and another service's values must be
denied. Clearing uses `SCAN MATCH query:v2:tls:* COUNT 100` and at most 100 keys per `DEL`, checking
every returned key against the literal namespace. Redis ACL key patterns do **not** restrict
`SCAN`'s enumeration of key names: use a dedicated Query cache instance with no other service's
keys, rather than claiming that the key ACL alone hides shared-instance metadata.

Roll out in stages: provision the TLS-only endpoint, ACL, and Secrets first; then roll Query with
the new `query:v2:tls` prefix. It starts cold and repopulates from its own PostgreSQL projections,
so old plaintext `query:v1` entries are never trusted by new managed replicas. Keep PostgreSQL
fallback available throughout; after old replicas drain, allow their 30-second entries to expire
and retire their endpoint access. Do not dual-read the old unprotected cache. Credential rotation
may overlap old/new provider-side passwords until the Secret rollout completes, then revoke the
old password. External ACL enforcement and the promoted endpoint remain operator-owned checks.

Run `./gradlew -q :services:query-service:redisSecurityTest` with Docker, OpenSSL, and the repository JDK/Gradle dependencies available.
JUnit prepares private certificate and ACL files in a temporary directory. Testcontainers starts three disposable
`redis:8.10.3-alpine` containers, selects their mapped ports, and waits for startup.
JUnit closes every container after the suite, including setup failures. It then removes the temporary files.
Each OpenSSL operation has a 30-second deadline. Fixture errors fail before container startup.
The six cases check trusted cache operations, certificate rejection, authentication failures, ACL restrictions, and cache namespace isolation.
Java CI runs this gate explicitly. Docker or fixture failures fail the gate instead of skipping it.

## Fixed Matching fleet

`matching-statefulset.yaml` defines the Phase 1 fleet: fifteen StatefulSet ordinals map directly to
Kafka partitions `0` through `14`. The workload obtains the ordinal from the StatefulSet
`apps.kubernetes.io/pod-index` label, so the production cluster must support that label. The native
runtime derives `matching-partition-%02d` from that ordinal and will process only after its own Lease
observation produces a valid `PartitionOwnershipPermit`.

Apply `matching-headless-service.yaml`, `matching-lease-rbac.yaml`, and
`matching-partition-leases.yaml` before the StatefulSet. The Role intentionally has no `create`
verb: all fifteen Lease objects are pre-created, and a pod may only get, patch, or update their known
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

The base owns the bounded local defaults. Staging and production share
`overlays/matching-high-capacity-patch.yaml`. Kustomize must render these values:

| Overlay | Orders per side per book | Output ring slots | Pending publications | Distinct commands | Matching Pod QoS |
| --- | ---: | ---: | ---: | ---: | --- |
| Base / local | 1,024 | 524,288 | 524,288 | 500,000 | Burstable |
| Staging | 4,096 | 2,097,152 | 1,500,000 | 4,000,000 | Guaranteed |
| Production | 4,096 | 2,097,152 | 1,500,000 | 4,000,000 | Guaranteed |

The local design goal fills both sides of 150 books once: `150 × 2 × 1024 + 1 = 307201`
distinct commands, including the session barrier. The promotion-template goal fills, cancels,
and refills both sides once: `150 × 2 × 4096 × 3 + 1 = 3686401` distinct commands.
The output ring must hold `book_count × 2 × orders_per_side + 2` slots, including the end marker.
The pending-publication limit must be at least `book_count × 2 × orders_per_side + 1`.
The current approved market-reference artifact assigns 1,928 instruments to 15 partitions,
or 128/129 books per owner. The 150-book envelope permits a larger approved assignment.

The staging and production entries are offline configuration templates. Their acceptance is
limited to rendered manifest/schema consistency and capacity arithmetic; only the local
150-book fill-once workload is required as an executable capacity test. An additional
Core-only high fill-cancel-refill run is retained as optional measurement evidence.

The standard artifact source is the reviewed immutable `matching-daily-artifact` ConfigMap, whose
`market_reference.json` and external `market_reference.sha256` are mounted at
`/etc/simplematch/market-reference/market_reference.json` and
`/etc/simplematch/market-reference/market_reference.sha256`. Create the immutable session ConfigMap
from `matching-session-config.example.yaml` only after replacing its trading-day, session-ID, and
Matching image-digest placeholders. The daily artifact ConfigMap itself is generated from approved
canonical bytes and is never changed during an open session. Risk and Matching must use the same
artifact checksum, trading day, and image digest before the Gateway can open.

When the final artifact exceeds 900 KiB, use the reviewed
`matching-artifact-oci-data-image-patch.json` in the deployment renderer instead. It replaces the
ConfigMap volume with an `emptyDir` populated by a digest-pinned data-image init container, while
preserving the same runtime artifact path. The init container declares equal 100m CPU and 64Mi
memory requests and limits. This preserves Guaranteed QoS for staging and production, where both
regular containers also have equal requests and limits. The local Pod remains Burstable. The
100m/64Mi values are a bounded configuration candidate, not a measured copy-time or memory
guarantee for larger artifacts. Replace the placeholder digests in both manifests with approved
image digests before deployment.

`./gradlew manifestCheck` validates rendered schemas and basic workload probes
without a live cluster. See the [validation scope](../../docs/verification/manifest-validation.md). The normal recovery procedure is in
[Matching fleet recovery](../../services/docs/platform/matching-fleet-recovery.md).

The strict live gate is bash scripts/verify-matching-fleet-live.sh. It requires all 15 pods to be
Ready with real digest-pinned images, current per-ordinal Lease holders, Bound
ReadWriteOncePod PVCs, and 15 distinct nodes. The complete Kafka, PostgreSQL, and external
QuickFIX sequence is recorded in
[Production Live Certification](../../docs/verification/local-production-like-certification.md).

The current complete-local selection is `./gradlew --no-daemon verifyAll`.
Its `verifyKubernetes` owner builds run-owned images and runs the selected
Kubernetes `resting-buy` scenario against disposable infrastructure.
The former Shell production-like aggregate and independent Compose phases retired
under Issue #202 S5 P5b. This selected scenario does not certify 15 physical
nodes or an external production runtime. The historical investigation is in
[Historical local production-like Kubernetes workload startup investigation](../../docs/archive/local-production-like-kubernetes-workload-startup.md).
