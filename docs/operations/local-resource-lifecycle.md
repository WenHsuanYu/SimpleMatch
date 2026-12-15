# Local image and resource lifecycle

The reusable `simplematch-live` kind cluster treats application images as reproducible cache, not permanent node-local state. Each kind node owns an independent containerd content store and overlayfs snapshot store, so preloading the complete SimpleMatch image inventory into every node multiplies disk usage even when a workload never runs there.

This document describes the staged local-lab design implemented by the repository. It is bounded development evidence, not a production HA or storage-HA claim.

## 1. Cleanup ownership and ordering

Apply the [Local lifecycle](../development/development-workflow.md#incremental-local-kubernetes-development)
before creating or reusing a Kind environment. Resolve retained diagnostics
and ownership explicitly; serialize fixed-tag runs and never automatically
remove an existing cluster to free resources. Host FD/inotify tuning is a separate
operator decision based on resource attribution, not routine cleanup.

### Exact resource cleanup

Before image cleanup, inventory host Docker images and node containerd content.
Check references from containers, Pods, Jobs, deployed image identities, rollback versions, and retained evidence.
Review each image candidate as described in [image retention](#7-image-retention).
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
when the authorized cleanup scope includes disposable namespaces and unused CRI images on the target cluster.
Verify the Docker daemon and kind cluster identity before using the script.
Check that all matching namespaces belong to the cleanup scope.
Confirm that affected runs have ended. Use exact resource cleanup if the script would affect resources outside the authorized scope.
Use exact resource cleanup if a protected image must remain in the node cache.

Every certification or resilience namespace that routine cleanup may remove must carry:

```text
simplematch.io/lifecycle=disposable
simplematch.io/managed-by=<runner>
simplematch.io/run-id=<id>
```

`simplematch.io/lifecycle=disposable` is the only automatic namespace-deletion authority. Namespace prefixes are not ownership evidence. Historical unlabeled namespaces remain untouched unless a human explicitly labels them or rebuilds the whole local lab.

The default path follows the kind cleanup sequence:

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
```

These observations are optional diagnostics, not a cluster-creation gate.

After a deployment test, inventory Docker builder caches, generated build caches, and duplicate image tags.
Remove only verified stale run-owned caches or unused image aliases in the authorized cleanup scope.
Keep caches that active or planned workflows need. Use ownership and references to assess older tags and shared layers.
Compare host Docker and node containerd storage before and after image cleanup.
Use the same daemon and nodes for both measurements.
Report Docker, BuildKit, kind containerd, VM filesystem, and host filesystem measurements separately where applicable.
Use the host filesystem measurement to report reclaimed host space. Keep overlapping measurements separate.

## 3. Native local image transport

Local verification and manual Kind deployments use original application images
from the native build tools. No repository-managed registry or publication
lock is required. Operators select the intended Docker daemon and Kind cluster,
serialize fixed-tag builds and load the current images into every eligible node
before deploying or replacing workloads. Use `docker image save --platform
linux/amd64` and `kind load image-archive`, or native `kind load docker-image`
for an explicitly selected image. Use native Kustomize for operator-owned
manifest rendering; select the approved daily OCI data image and immutable
Matching session ConfigMap as described in
[deployment configuration](../../deploy/k8s/README.md). Import alone does not
replace a running container or authorize a trading session.

### Kind worker image execution and recovery

For disposable Local verification, Docker selects linux/amd64 during build,
pull and export; kind and containerd own image import and content integrity.
The Jupiter runner in both Local and Hosted exports the selected original CNB images together
to avoid duplicating shared layers across archives, then loads the archive
into each eligible worker sequentially. Other images keep their existing
individual acquisition paths.
Use the normal `IfNotPresent` workload policy and actual readiness, Job
completion and business checks. Do not run per-worker execution probes or
independent CRI/Pod image-ID comparisons. Keep the Matching session digest
as a domain input. External digest-pinned dependencies retain their native pull path.

If a Pod reports `exec format error`, a missing layer digest, a snapshot error, or an image startup failure:

1. Identify the Pod, its node, and the exact pinned image. Verify the host and node architectures and the image platform.
2. Verify that the same image runs on a compatible runtime outside the affected node.
3. If the evidence identifies stale content on that node, remove only the affected image through supported runtime commands.
   Leave snapshot management to containerd. Reload the selected local image or pull the exact external pinned image again.
4. After the targeted repair, verify the affected workload. Preserve the original and new observations.
5. If containerd state remains inconsistent, preserve the diagnostics and propose a canonical cluster rebuild.
   Follow the [hard-reset authorization rules](#5-hard-reset-ownership) before deleting or rebuilding the cluster.

If a PVC remains `Pending`, inspect the consumer Pod's scheduling and the PVC events.
With `WaitForFirstConsumer`, volume binding depends on the consumer's scheduling.
Verify the local-path provisioner, its helper Pod, and the target node's container runtime before attributing the failure to configuration.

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

## 4. Kubelet image-cache policy

The canonical local kind cluster configures local-only kubelet image GC:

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
host Docker images, build caches or application PVCs.
Direct-import development must be able to reload a needed image before
replacement.
Do not change the policy or rebuild a protected cluster just to reclaim
space; use the existing authorized cleanup path only when justified.

## 5. Hard-reset ownership

Get explicit workstation-owner authorization before deleting or rebuilding the canonical cluster or removing any separately managed historical registry resources.

Hard reset centralizes destructive ownership rather than reimplementing resource managers:

```text
canonical cluster deletion
-> scripts/manage-simplematch-live.sh delete
```

Canonical kind deletion also checks Docker's cluster-label inventory independently
of `kind get clusters`. If the kind CLI is missing or discovery fails while node
containers remain, the manager must still verify identity before any generic
container cleanup. A failed Docker inventory query is not evidence that the
cluster is absent: hard reset stops. A manager refusal likewise stops subsequent
cleanup. This is not an atomic reset across multiple selected clusters.

Project-scoped cleanup can remove selected Kind clusters, unreferenced SimpleMatch-tagged host images, and repository-generated build/evidence state. Retire any legacy non-Kind SimpleMatch runtime separately before removing shared generated state. Workstation operators can opt in to daemon-global operations with the aggressive options:

```text
docker container prune
docker image prune --all
docker volume prune --all
docker network prune
docker builder prune --all
docker buildx prune --all
```

The default hard reset does not remove unrelated project resources, `kindest/node` images, upstream dependency images, or daemon-wide builder/buildx cache merely because they are unused.

## 6. Build contexts and host cache budget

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

## 7. Image retention

Inventory host Docker and node-local references, live workloads/Jobs and
retained evidence before retiring images. Preserve current artifacts, required
rollback versions and original artifacts needed to repeat retained verification.
Distinguish OCI manifest/index digests from image config IDs. A successful new
build does not retire an older image. Keep PRESERVE and UNKNOWN identities;
remove only exact RETIRE identities after checking authorization and references.
Do not delete historical registry data, manifests or volumes as a consequence
of source retirement. They require separate explicit owner approval.

## Validation contract

Deterministic validation covers:

- lifecycle label ownership and fail-closed namespace/PV observation;
- native image build selection and manifest validation;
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

Kubernetes Integration checks the retained native image build contract.
The Testcontainers CDC suite checks Kafka Connect transport recovery; the retired 62-phase
Shell certification runner no longer has an executable owner.
