# Verification-only Kubernetes resources

This directory contains repository-owned Kubernetes resources that are applied only by verification harnesses. They are deliberately excluded from the normal application overlays under
`deploy/k8s/overlays/`.

The separation is intentional:

- application overlays describe the SimpleMatch runtime;
- verification manifests describe bounded, disposable test workloads that observe that runtime;
- environment adapters provide run-specific data and lifecycle control without embedding Kubernetes
  YAML or duplicating deployment policy.

## RM-1 Risk-to-Matching verifier

`risk-matching-e2e-verifier-job.yaml` is the stable Kubernetes contract for
the `:tools:kubernetes-tests:kubernetesTest -PkubernetesScenario=risk-command` Jupiter entry in `tools/kubernetes-tests`.

The manifest owns:

- the dedicated verifier image;
- `Job` retry/deadline semantics;
- Pod/container security contexts;
- resource requests and limits;
- Market Reference mounts;
- the writable `/tmp` volume for the JVM;
- the exact Java CLI argument wiring.

Run-specific facts are not templated into this file. The environment adapter creates one immutable
`risk-matching-e2e-run` ConfigMap containing:

- `SIMPLEMATCH_RM1_TRADING_DAY`;
- `SIMPLEMATCH_RM1_ACCOUNT_ID`;
- `SIMPLEMATCH_RM1_SIDE`;
- `SIMPLEMATCH_RM1_RUN_ID`;
- `SIMPLEMATCH_RM1_TIMEOUT_SECONDS`.

The Job consumes that ConfigMap through `envFrom`, and its argument list references those variables.
This keeps deployment policy reviewable while preserving a strict boundary between static Kubernetes
configuration and per-run test data.

The image runs the typed verifier directly. The host reads one structured business
observation from the successful Job Pod's native log after completion, and compares
it with the durable admission and Outbox records. No file hand-off or custom verdict
is required.

For formal acceptance, the operator records the clean committed revision
and keeps source and approved inputs unchanged. Gradle builds the selected
images in the selected Docker context. Native AMD64 image import, workload readiness
and Job completion establish infrastructure operation. Render the Job using
`deploy/k8s/overlays/risk-verifier-oci-artifact` and select the same daily data image
as the other consumers; its init container checks the expected session SHA.
Each run has a new namespace, account UUID and evidence directory. The
`matching-open-barrier-job.yaml` resource publishes native Open Barriers for the same approved
artifact before Risk is started. See the [RM-1 runbook](../../../docs/verification/risk-matching-command-e2e.md)
for disposable cluster operation and native cleanup.

**Local RM-1 certification boundary:** the verifier's Kafka probe now defaults
to `LOCAL_5_400` (five partitions), matching the native Open Barrier fixture.
The Job need not carry a second topology selector for this single-profile
configuration. The deployed RM-1 scenario must still pass in an owned run
before claiming Local acceptance; see the RM-1 runbook.

Validate the manifest contract with:

```bash
./gradlew :tools:kubernetes-tests:manifestTest
```

Do not add production credentials or Secrets to verification ConfigMaps. If a future verifier needs
credentials, add a narrowly scoped Secret/RBAC contract rather than extending this run ConfigMap.
