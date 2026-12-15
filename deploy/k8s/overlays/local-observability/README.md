# Opt-in Local metrics diagnostics (Issue #322)

This overlay is **not part of the regular Local deployment**. It composes
`../local` with one Prometheus, one Grafana and one bounded read-only Matching
JSON adapter. Only this overlay enables the Query Prometheus endpoint. It does not
change the ordinary Local deployment, critical readiness,
Gateway admission authority, Kafka consumer groups or Matching lease/Ring paths.
Do not use Grafana, Prometheus scrape timestamps or adapter observations as
substitutes for broker, PostgreSQL, durable Gateway audit or public FIX oracles.

The pinned images in this overlay are **linux/amd64 platform digests** from
their corresponding multi-architecture tags. For a different node architecture,
resolve and review the appropriate platform digest before deploying; do not
silently select a different image or replace the digest with `latest`.
Validate the precise platform manifest with `docker buildx imagetools inspect
repository@sha256:platform-digest`, not `docker manifest inspect tag@platform-digest`:
the latter can fail because a tag resolves to a different multi-architecture
index digest even when the platform manifest is available. The three current
platform manifests were independently resolved by digest without pulling images.

Render the opt-in manifest without applying it to a running cluster:

```sh
kubectl kustomize deploy/k8s/overlays/local-observability --load-restrictor LoadRestrictionsNone
```

Retain the focused exporter regression for its HTTP and source-freshness contract.
Use the existing Gradle manifest check for the shared campaign overlay:

```sh
python3 -B -m unittest discover -s deploy/k8s/overlays/local-observability/tests -p native_exporter_test.py -v
./gradlew :tools:kubernetes-tests:manifestTest
```

These optional verification tests are not deployment dependencies. The
temporary stack-smoke harness remains retired. Inspect the diagnostic stack
directly with its native interfaces. The shared business scenario uses actual
source and business non-effect controls, not Prometheus or Grafana responses.
Use the selected owned Local environment; no separate Fresh Kind campaign
is required by the current L0–L3 policy.

This is the previously approved diagnostic baseline, not complete #341
diagnostic coverage. Native SDK qualification and the remaining runtime and
infrastructure telemetry are separate diagnostic work. The off-loop safety
observation handoff retains its independent safety contract; deployment of
this fallback does not establish that contract.

The `LoadRestrictionsNone` option is required by the pre-existing `../local`
base layout, which references files outside its immediate directory. The
normal Local manifest is intentionally left unmodified. Rendered YAML is a
deployment candidate only; it is **not proof** of a healthy monitored service.

For the **one run-owned, isolated Local lab namespace**, install only after its
core prerequisites are genuinely deployed. Do not apply the resulting combined
manifest to a foreign, shared or unauthorized canonical cluster, or
reinitialize authoritative state as an observability convenience. To inspect a deployed lab, use
the exact kubeconfig, context and namespace acquired by that owned run:

```sh
kubectl --kubeconfig "$OWNED_KUBECONFIG" --context "$OWNED_CONTEXT" \
  -n "$OWNED_NAMESPACE" port-forward service/simplematch-prometheus 9090:9090
kubectl --kubeconfig "$OWNED_KUBECONFIG" --context "$OWNED_CONTEXT" \
  -n "$OWNED_NAMESPACE" port-forward service/simplematch-grafana 3000:3000
```

Prometheus targets live at `http://127.0.0.1:9090/targets` in the first tunnel;
Grafana is served at `http://127.0.0.1:3000/` in the second. These are
**operator-local port forwards**, not public Ingress resources. Grafana has
anonymous Viewer access and its built-in Basic login is disabled: never expose the
service beyond ClusterIP or the operator-local loopback. Dashboard provisioning
points to the in-namespace Prometheus. The exporter scrapes the five immutable
`matching-0`…`matching-4` read-only runtime JSON documents; source errors are
diagnostic failures, not a reason to force Gateway PAUSE.

Scrape paths deliberately differ: Gateway `/prometheus`; Risk, Account,
Persistence and Query `/actuator/prometheus`; Matching adapter and standalone
Unified Market Data `/metrics`. UMD uses its dedicated internal 9108 Service,
with ingress restricted to Prometheus; ordinary Local has no metrics listener.
Query shares the existing internal 8086 HTTP service and exact read-only
endpoint security rule. NetworkPolicy constrains peers and ports, not HTTP
paths. No external ingress is introduced. Risk's CDC lag and source
freshness derive from `simplematch_delivery_observations`, whereas the Gateway
state gauge is only the instantaneous sampled state. Gateway transition
counters increment **after durable audit persistence** when successive audited
gate states change, not for accepted no-op operations. Eleven finite legal
transition series are initialized to zero at service startup so an initial
OPEN→PAUSE can survive a missed-state scrape. Audit append failures can still
leave a process-local counter without an authoritative prior state; for that
reason no transition metric, sampled graph, or previous-state label replaces
the durable PostgreSQL audit and independent source facts. Missing scrapes,
counter restarts and absent time-series cannot prove a
transition did not occur. Consult the PostgreSQL audit and source oracles for
authoritative classification. A broker offset is not a count of FIX orders.

Prometheus keeps at most two hours/128 MB of TSDB data; storage uses a bounded
`emptyDir`. Grafana and exporter also have explicit CPU/memory bounds. Every
container disables its ServiceAccount token mount, runs without privilege
escalation and has no Kafka, database or Kubernetes control-plane privileges.
Pod-scoped ingress and egress policies allow Prometheus to reach only Java
metrics and the Matching exporter, Grafana to reach only Prometheus, and
the exporter to read only five Matching runtime-status HTTP endpoints
(plus internal DNS).
Ingress allows only Grafana→Prometheus and Prometheus→Native exporter; Grafana
accepts no ordinary Pod ingress. Port-forward works through the Kubernetes
control plane, whose handling of host-originated traffic depends on the CNI;
do not claim NetworkPolicy enforcement until an owned Local deployment checks it.
Do not retain this optional stack as a long-lived service. Delete **only the
resources created by the owned disposable run**, after transferring concise
validation receipts to the relevant GitHub Issues; never delete other work or
canonical cluster resources.
