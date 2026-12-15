# Local registry and resource lifecycle

The reusable `simplematch-live` kind cluster treats application images as reproducible cache, not permanent node-local state. Each kind node owns an independent containerd content store and overlayfs snapshot store, so preloading the complete SimpleMatch image inventory into every node multiplies disk usage even when a workload never runs there.

This document describes the staged local-lab design implemented by the repository. It is bounded development evidence, not a production HA or storage-HA claim.

## 1. Cleanup ownership and ordering

Apply the [Local lifecycle](../development/development-workflow.md#incremental-local-kubernetes-development)
before creating or reusing a Kind environment. Resolve retained diagnostics
and ownership explicitly; serialize fixed-tag runs and never automatically
remove an existing cluster to free resources. Host FD/inotify tuning is a separate
operator decision based on resource attribution, not routine cleanup.

### Exact resource cleanup

Before image cleanup, inventory host Docker images, node containerd content, and registry manifests, tags, and digests.
Check references from containers, Pods, Jobs, deployed image identities, image locks, rollback versions, and retained evidence.
Review each image candidate as described in [registry digest retention](#9-registry-digest-retention-and-dry-run).
Keep running containers, the canonical kind cluster, referenced images, persistent named volumes, and unrelated resources.
For manual cleanup, remove only verified RETIRE images, exact stopped run-owned containers, or run-owned disposable volumes.
Recheck each identity and its references immediately before removal.
Verify the remaining inventory and record removed identities.

### Exceptional explicit cleanup with cluster-wide CRI pruning

Normal application updates rely on kubelet image GC, not a prune after
each rollout. The following existing path is for explicitly authorized
resource cleanup when ordinary GC is insufficient or immediate recovery
of idle disk space is necessary; it is not part of the development loop.

Agents may run the default cleanup path of [`scripts/simplematch-clean-local-disk.sh`](../../scripts/simplematch-clean-local-disk.sh)
when the authorized cleanup scope includes the selected Compose project, disposable namespaces, and unused CRI images on the target cluster.
Verify the Docker daemon and kind cluster identity before using the script.
Check that the selected Compose project and all matching namespaces belong to the cleanup scope.
Confirm that affected runs have ended. Use exact resource cleanup if the script would affect resources outside the authorized scope.
Use exact resource cleanup if a protected image must remain in the node cache.

Every certification or resilience namespace that routine cleanup may remove must carry:

```text
simplematch.io/lifecycle=disposable
simplematch.io/managed-by=<runner>
simplematch.io/run-id=<id>
```

`simplematch.io/lifecycle=disposable` is the only automatic namespace-deletion authority. Namespace prefixes are not ownership evidence. Historical unlabeled namespaces remain untouched unless a human explicitly labels them or rebuilds the whole local lab.

The default path removes the selected Compose project and its volumes before the kind cleanup sequence:

```text
delete lifecycle-labeled namespaces
-> wait for namespace deletion
-> successfully observe that their PV claim references are gone
-> crictl rmi --prune on kind nodes
```

Kubernetes observation failure is not interpreted as resource absence. If namespace or PV state cannot be confirmed, cleanup fails before CRI image pruning. Normal cleanup never deletes containerd snapshot files directly.
Use this script's checked sequence for cluster-wide CRI pruning. Check the final inventory for results.
The script can report a failed node prune as a warning and continue to the next node.
Reserve daemon-wide Docker prune options for workstation operators.

## 2. Read-only resource observations

Use native commands directly after confirming the authorized Docker daemon,
Kind cluster, Kubernetes context and node identities. Set `cluster`, `context`
and `node` to the verified target names before running these examples:

```bash
docker system df
docker buildx du
kind get nodes --name "$cluster"
kubectl --context "$context" get namespaces -l simplematch.io/lifecycle=disposable
kubectl --context "$context" get pods --all-namespaces
kubectl --context "$context" get pv
docker exec "$node" du -xhd1 /var/lib/containerd
docker exec "$node" crictl ps -a --state Exited
docker exec "$node" crictl pods --state NotReady
docker volume inspect simplematch-local-registry-data --format '{{.Mountpoint}}'
```

Measure the verified registry mount with `du -sh` only where the Docker
storage backend exposes that path. These observations are optional diagnostics.

After a deployment test, inventory Docker builder caches, generated build caches, and duplicate image tags.
Remove only verified stale run-owned caches or unused image aliases in the authorized cleanup scope.
Keep caches that active or planned workflows need. Use ownership and references to assess older tags and shared layers.
Compare host Docker, node containerd, and registry storage before and after image cleanup.
Use the same daemon and nodes for both measurements.
Report Docker, BuildKit, kind containerd, registry, VM filesystem, and host filesystem measurements separately where applicable.
Use the host filesystem measurement to report reclaimed host space. Keep overlapping measurements separate.

`manage-simplematch-live.sh create` requires native readiness, topology and
storage verification, including successful deletion of the owned probe namespace
and disappearance of its PV claim references. Disk observations do not determine
creation success. Compare measurements from the same verified node identities;
recreated nodes are different resources even when names match.
No fixed disk-size threshold or diagnostic observation authorizes cluster recycle.

## 3. Staged local image transport

The public transport contract is:

```text
registry   # default
kind-load  # explicit compatibility fallback
```

The default registry is repository-owned and local-only:

- logical host: `localhost` (not configurable to a remote hostname);
- port: `5001` by default and locally configurable;
- container: `simplematch-local-registry`;
- image: `registry:3`;
- restart policy: `unless-stopped`;
- data volume: `simplematch-local-registry-data`;
- host publication: `127.0.0.1:<port> -> container :5000`;
- Docker network: `kind` by default.

Each kind node receives `/etc/containerd/certs.d/localhost:<port>/hosts.toml`, which maps the logical image endpoint to `http://simplematch-local-registry:5000` on the Docker `kind` network. The host can therefore push to `localhost:<port>`, Kubernetes can keep the same image reference, and only a node that schedules a workload needs to pull that image.

A same-named registry container is reused only after verifying its configured image, restart policy, data volume, and published port. The logical host is deliberately fixed to `localhost`; allowing a remote host would make a workflow intended for local-only publication capable of crossing that ownership boundary.

The explicit image-preparation fallback remains available through:

```bash
bash scripts/prepare-local-kubernetes-images.sh --transport kind-load
```

or:

```bash
bash scripts/render-local-kubernetes-manifest.sh \
  --artifact-image simplematch-market-reference-data:local \
  --transport kind-load --namespace simplematch-local \
  --output out/simplematch-local-kind-load.yaml
```

These commands prepare images or render manifests; neither starts a certification run.
Build and load the daily OCI data image separately from the application images;
registry rendering requires the selected local registry digest reference instead.
Build tools retain their ordinary caches. Registry publication still supplies immutable
runtime image references through the existing image adapters.

### Kind worker image execution and recovery

For disposable Local verification, Docker selects linux/amd64 during build,
pull and export; kind and containerd own image import and content integrity.
The Local Jupiter runner exports the selected original CNB images together
to avoid duplicating shared layers across archives, then loads the archive
into each eligible worker sequentially. Other images keep their existing
individual acquisition paths; Hosted transport remains unchanged.
Use the normal `IfNotPresent` workload policy and actual readiness, Job
completion and business checks. Do not run per-worker execution probes or
independent CRI/Pod image-ID comparisons. Keep the Matching session digest
as a domain input. For canonical registry deployments, follow the selected
transport's pinned digest and runtime procedures.

If a Pod reports `exec format error`, a missing layer digest, a snapshot error, or an image startup failure:

1. Identify the Pod, its node, and the exact pinned image. Verify the host and node architectures and the image platform.
2. Verify that the same image runs on a compatible runtime outside the affected node.
3. If the evidence identifies stale content on that node, remove only the affected image through supported runtime commands.
   Leave snapshot management to containerd. Pull the exact pinned image again.
4. After the targeted repair, verify the affected workload. Preserve the original and new observations.
5. If containerd state remains inconsistent, preserve the diagnostics and propose a canonical cluster rebuild.
   Follow the [hard-reset authorization rules](#7-hard-reset-ownership) before deleting or rebuilding the cluster.

If a PVC remains `Pending`, inspect the consumer Pod's scheduling and the PVC events.
With `WaitForFirstConsumer`, volume binding depends on the consumer's scheduling.
Verify the local-path provisioner, its helper Pod, and the target node's container runtime before attributing the failure to configuration.

## 4. Publication and digest lock

Image responsibility is split by concern:

```text
scripts/lib/local-image-inventory.sh
    canonical service/build/repository identity

scripts/lib/local-image-transport.sh
    transport policy, digest-lock semantics, rendering profiles

scripts/prepare-local-kubernetes-images.sh
    explicit registry or legacy kind-load preparation

scripts/publish-local-images.sh
    tag/push canonical images and atomically publish a digest lock

scripts/normalize-local-images-for-kind.sh
    legacy kind-load transfer normalization only

scripts/render-local-kubernetes-manifest.sh
    transport-aware Kustomize rendering
```

`build-local-images.sh --list` and the publisher consume the same canonical image inventory rather than maintaining duplicate service lists or parsing one another's human-readable output.

Registry preparation never executes `normalize-local-images-for-kind.sh`.
That script serves the explicit legacy `kind-load` path. Hosted verification
retains `Dockerfile.kind-normalized` for the CNB layer-import workaround.
Local verification builds original CNB images under the fixed verification
tag and imports AMD64 archives directly. Qualification requires actual
readiness and business execution of all selected workloads, not import alone.
Retain the workaround where native execution has not been established.
Fresh-state verification does not qualify a Preserve State rollout. Retire the
legacy Shell preparation and rendering options only after the necessary
direct-import operations have been qualified in an explicitly owned existing
deployment, with state preservation and the affected business assertions.

The lockfile format is:

```text
service|source-image|registry-tag|registry-digest-reference
```

Publication tags each selected local image under `localhost:<port>/<repository>:<tag>`, pushes it, captures the reported OCI manifest digest, validates the complete lock, and atomically replaces the output lockfile. Temporary host-side registry tags are removed after publication; the registry content remains addressable by digest.

Lock validation binds every entry to the canonical inventory: service identity, source repository, source/registry tag agreement, registry tag/digest repository agreement, configured local registry endpoint, uniqueness, and lowercase `sha256` digest shape are checked before use.

During certification, per-image publication results are combined into one complete immutable `local-images.lock`. Deployment consumes the complete lock with immutable runtime references.

## 5. Digest-based Kustomize rendering

Registry rendering uses a transient outer Kustomization rather than modifying the tracked local overlay. It injects `images:` transformations that replace local application image names with exact registry digest references:

```text
localhost:<port>/<repository>@sha256:<digest>
```

Registry mode accepts only repository-owned rendering profiles:

- `full`: every application image represented by the local overlay must be present;
- `matching-only`: exactly the Matching image for the Matching fleet-only certification path.

Arbitrary partial locks are rejected. After Kustomize runs, the renderer verifies that every selected image exactly matches the expected digest reference. A full registry render also rejects any remaining mutable `:local` application image. Output replacement is atomic: a failed render leaves the previous valid output intact.

`kind-load` rendering intentionally performs no registry image substitution and preserves the tracked local image references. This compatibility mode does not change the registry rule that mutable `:local` references are not valid registry runtime identity.

For Matching, registry mode uses the registry OCI manifest digest as
runtime/session/Open Barrier identity. Direct import uses the exact local Docker
image identity because it imports that image into kind. The fleet check's
`--allow-local-image IMAGE` option also serves native Jupiter verification; it
requires the exact selected workload image reference independently of the legacy
Shell transport. Preserve the session image identity and the Lease, readiness
and PVC checks when retiring that transport.

## Complete-local verification boundary

The [L0–L3 Spec acceptance policy](../verification/local-production-like-certification.md#spec-level-acceptance-policy)
governs ticket closure, compatible evidence, deployment isolation and normal
cache reuse. Select native entry points according to the owning Spec.
Formal verification requires a clean committed Git revision and stable source
throughout the run. Operators serialize runs sharing the fixed verification-local
tag on a Docker daemon; no OS lease is acquired. Native tasks select the
required profiles and report failures. Artifact and business image identity
checks remain mandatory. Focused dirty-source tests are not formal acceptance.
The selected Kubernetes owner prepares its required images and run-owned namespace resources.

## 6. Kubelet image-cache policy

After the registry/digest path is established, the canonical local kind cluster configures local-only kubelet image GC:

```text
imageMinimumGCAge: 2m0s
imageMaximumGCAge: 0s
imageGCHighThresholdPercent: 80
imageGCLowThresholdPercent: 70
```

`manage-simplematch-live.sh verify` reads the effective kubelet config from all four canonical nodes and fails on drift. The Local operator and Hosted Kind owner also use
[`deploy/kind/local-four-node.yaml`](../../deploy/kind/local-four-node.yaml)
at cluster creation. Effective settings on an existing cluster must not be
inferred from the file alone.

Native [kubelet image GC](https://kubernetes.io/docs/concepts/architecture/garbage-collection/)
is the normal node-cache lifecycle owner. Pressure-based collection targets
70% after crossing 80%; the owner selected the upstream age defaults
(minimum two minutes, no maximum age). Unused images are not collected
solely because of age. Kubelet checks periodically and protects in-use
images. The thresholds are not a storage quota
or a guarantee of immediate reclamation. Containerd may retain shared
layers and snapshots until references disappear. GC does not remove
host Docker images, build caches, registry content or application PVCs.
Direct-import development must be able to reload a needed image before
replacement; registry-backed workloads can pull their retained digest.
Do not change the policy or rebuild a protected cluster just to reclaim
space; use the existing authorized cleanup path only when justified.

The live registry smoke is the reliability gate for this ordering. It creates the real 1-control-plane/3-worker cluster, verifies topology and storage, publishes a canonical Matching image through the real publisher, renders the real digest lock, schedules a digest-backed Pod to one worker, and verifies that only the scheduled worker acquires the application repository.

## 7. Hard-reset ownership

Get explicit workstation-owner authorization before deleting or rebuilding the canonical cluster or purging registry data.

Hard reset centralizes destructive ownership rather than reimplementing resource managers:

```text
canonical cluster deletion
-> scripts/manage-simplematch-live.sh delete

registry deletion / data purge
-> scripts/manage-local-registry.sh delete [--purge-data]
```

The hard-reset script may read shared identity constants for planning and postcondition verification, but it does not call the registry deletion primitive directly.

Canonical kind deletion also checks Docker's cluster-label inventory independently
of `kind get clusters`. If the kind CLI is missing or discovery fails while node
containers remain, the manager must still verify identity before any generic
container cleanup. A failed Docker inventory query is not evidence that the
cluster is absent: hard reset stops. A manager refusal likewise stops subsequent
cleanup. This is not an atomic reset; selected Compose cleanup may already have
completed before the kind gate is reached.

Project-scoped cleanup can remove selected SimpleMatch Compose state, unreferenced SimpleMatch-tagged host images, and repository-generated build/evidence state. Workstation operators can opt in to daemon-global operations with the aggressive options:

```text
docker container prune
docker image prune --all
docker volume prune --all
docker network prune
docker builder prune --all
docker buildx prune --all
```

The default hard reset does not remove unrelated project resources, `kindest/node` images, upstream Compose images, or daemon-wide builder/buildx cache merely because they are unused.

## 8. Build contexts and host cache budget

The root `.dockerignore` excludes host-generated `vcpkg_installed/`: the native
Dockerfile resolves its own dependencies under its container build directory.
The Flyway-specific `deploy/docker/Dockerfile.flyway-runner.dockerignore` takes
precedence over that root file. It includes only the six service migration
and authorization SQL directories and the native SQL target guards. The image
extends the pinned official Flyway image; no Gradle project, cache, or Java
bootstrap executable belongs in the image.

Validate context changes through a real image build and the existing Flyway
entry point: every Flyway owner packaged by the current image must migrate
offline with a read-only root, repeated
migration must leave schema history unchanged, and packaged SQL must match the
source. Use a separate verification tag; replacing a context or building a smaller
image does not retire the previous image or establish aggregate certification.

Use the existing BuildKit GC mechanism with `builder.gc.enabled=true` and an
initial `defaultKeepStorage` budget of `20GB` per daemon. Check the effective
builder policy before changing it; this is a GC policy budget, not a hard limit on
all images, volumes or shared layers. Record build time and cache usage before
lowering the budget, distinguishing a fully cold build from one with retained
dependency caches and from an unchanged warm build. Keep high-cost native/Gradle
caches while they are required by an active build. Paketo `pack-cache-*.build`
and `.launch` volumes have a separate lifecycle: remove only individually
inventoried, run-owned disposable volumes from completed tests or explicitly
stale run-owned cache entries, after confirming no active build/container
reference. Preserve unrelated caches unless their removal has separate explicit
authorization.

For Docker Desktop, compare host free space and the disk image's allocated blocks
with VM filesystem usage. A successful reclaim/TRIM command is not proof that
host space was recovered. Use the [supported reclaim procedure](https://docs.docker.com/desktop/troubleshoot-and-support/faqs/linuxfaqs/)
and measure again; reducing the virtual disk maximum discards its existing data.
BuildKit GC and node-local kubelet GC are independent policies; see the
[BuildKit GC configuration](https://docs.docker.com/build/cache/garbage-collection/).

## 9. Registry digest retention and dry-run

Before retiring a digest, inventory the registry, Docker images, node-local
references, live workloads/Jobs, image locks and retained evidence. Preserve
current artifacts, explicitly required rollback versions and original artifacts
needed to repeat retained verification, including Boot exports. A tag count or an
absent container reference is not sufficient evidence of retirement. Distinguish
OCI index/manifest digests from image config IDs and keep unknown references
until their ownership is resolved. A successful new build does not retire an
older image. Host Docker, kind containerd, and the registry store separate
copies. Clearing one store does not clear the others.

Classify exact identities as PRESERVE, RETIRE, or UNKNOWN. Keep PRESERVE and
UNKNOWN. Review dependencies and authorization before removing any RETIRE
identity. Registry manifest deletion and actual GC require separate explicit
approval. Never use `manage-local-registry.sh delete --purge-data` to retire
one image. For the repository's `registry:3` container on Native Docker
context `default`, the non-destructive GC preview is:

```bash
docker --context default exec simplematch-local-registry \
  registry garbage-collect --dry-run /etc/distribution/config.yml
```

Verify the daemon, registry identity/config path and unchanged manifest inventory
around the preview. GC finds blobs without manifest references; old untagged
manifests can still retain layers, so a dry-run is not a retirement decision or a
promise of recoverable bytes. Actual GC requires a reviewed retirement list,
manifest deletion where appropriate, and a read-only registry or stopped writes
throughout the mark/sweep operation. Follow the [Distribution GC contract](https://distribution.github.io/distribution/about/garbage-collection/).
Registry GC does not remove host Docker images or worker containerd copies.

## Validation contract

Deterministic validation covers:

- lifecycle label ownership and fail-closed namespace/PV observation;
- local-only registry configuration;
- registry default plus explicit kind-load fallback;
- legacy normalizer isolation from the registry path;
- semantic digest locks and atomic publication;
- registry digest rendering and kind-load rendering;
- phase selection, fresh transport execution, current-run results, and partial-profile reporting;
- kubelet image-GC configuration;
- hard-reset manager delegation and aggressive-mode boundaries.

Run `./gradlew :tools:kubernetes-tests:test --tests '*HardResetSafetyTest'` for the behavioral deletion gate
regression. It executes the real hard-reset and manager entry points in a temporary
repository, with only fake Docker/kind tools on the child PATH. The checked-in
`scripts/testdata/hard-reset/baseline.json` defines expected exit status, diagnostic,
and deletion effects; assertion failures show the expected/actual difference.
It covers missing kind, failed discovery, manager identity refusal, failed Docker
observation, healthy deletion, an already absent cluster, and dry-run. This test
does not modify or certify a live Docker/kind deployment.

The isolated kind smoke proves registry publication, digest rendering, on-demand node pull,
and cleanup. The local-resource CI checks the remaining operator contracts.
The Testcontainers CDC suite checks Kafka Connect transport recovery; the retired 62-phase
Shell certification runner no longer has an executable owner.
