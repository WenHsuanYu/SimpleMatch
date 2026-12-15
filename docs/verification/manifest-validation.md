# Rendered manifest validation

Scope: [ADR-0018](../adr/0018-single-five-owner-topology-and-unified-market-data.md) selects only Local development and acceptance.
`:tools:kubernetes-tests:manifestTest` is static validation, not the complete Local runtime gate.
Staging/Production templates are deferred; the renderer rejects those profiles.

Run the shared local and CI check before deployment:

```shell
./gradlew :tools:kubernetes-tests:manifestTest
```

The task renders `local` with the pinned Kustomize binary.
It also validates every YAML workload in `deploy/k8s/verification/`.
Risk Command and Resting Buy select their resources through dedicated Kustomize
overlays, not Java resource-name filtering. Manifest tests verify the complete
Risk Command resource set and unchanged Local object policies, and verify
Resting Buy renders the whole Local topology without modifications.
It uses no Docker daemon or Kubernetes API.
JUnit reports appear in `tools/kubernetes-tests/build/reports/tests/manifestTest/`.

## Pinned inputs

| Input | Selected identity |
| --- | --- |
| Kustomize | `v5.8.1` |
| Kubeconform | `v0.8.0` |
| Kubernetes target | `1.36.1`, matching the checked-in kind node version |
| Strict schema source | `yannh/kubernetes-json-schema` revision `e0c72a1bc5f409d1685c0e1323460c8a98cd7459` |
| Content verification | SHA-256 for each tool archive and each selected schema in [manifest-check.json](../../config/manifest-check.json) |

The task requires the project JDK, `curl`, and `tar`.
It downloads build inputs beneath `tools/kubernetes-tests/build/manifest-inputs/` and checks their content hashes.
It extracts executables again from verified archives, then uses local schemas during validation.
Normal input downloads remain cached. The validation task executes on every invocation.
Changing the pinned inputs selects a separate build cache directory.
Remove a reported corrupt input from that build directory before downloading it again.

Kubeconform runs with strict validation and an explicit Kubernetes version.
Missing schemas fail. The configuration defines no custom-resource exceptions or ignored resource kinds.
A new resource schema requires an explicit source and content pin.
Any future exception also requires a reviewed owner for the uncovered validation.
See the upstream [schema-location and strict-validation documentation](https://github.com/yannh/kubeconform/tree/v0.8.0#overriding-schemas-location).

## Basic project rule and scope

Each Deployment and StatefulSet must contain a container with both startup and readiness probes.
Kubernetes schemas permit these probes to be absent, so the project checks this condition separately.
Basic rejection examples cover invalid schema, an unknown resource schema, empty input, and missing workload probes.

The Matching manifest test also checks rendered capacity values and their cross-field bounds.
It requires an output ring large enough for the Local 400-book event burst
plus its marker, a pending publication limit that covers the burst, and a
deduplication cap for the Local fill-once command goal.
It checks the CPU and memory requests and limits of every regular and init container to determine
Local Matching Pod Burstable QoS, including the optional OCI
artifact-data-image fallback. Local must not require a static CPU Manager node selector.
These assertions do not measure memory or transaction throughput.


Schema acceptance does not establish admission, storage, scheduling, networking, image execution, TLS enforcement, or business behavior.
Those properties require their actual runtime interfaces and current evidence.
The existing Kubernetes scenario and complete certification entry points retain their runtime checks.
This offline task does not establish a deployment or aggregate certification PASS.
No external template render or runtime acceptance is claimed.

## Callers and Helm

Kubernetes Integration selects this Gradle validation task through
`prepareKubernetesImageInputs`; it is also available directly for Local checks.
A standalone `:tools:kubernetes-tests:manifestTest` is not a complete
Local deployment, readiness, or cleanup certification.

Kustomize remains the rendering owner. The direct module task retains strict
validation and verified tool/schema acquisition; there is no root alias.
Only independently useful security and cross-component configuration contracts
are retained alongside the native render and validation.
