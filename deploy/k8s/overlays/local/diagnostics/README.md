# Standard Local diagnostics

The complete `../` Local backend includes Prometheus, Grafana, OpenTelemetry
Collector and Tempo. This directory groups their resources; it is not an
alternative backend deployment. The focused Risk-command fixture excludes
diagnostic resources. See the [observability specification](../../../../../services/docs/platform/observability.md).

Render the complete Local manifest and run its existing checks:

```sh
kubectl kustomize deploy/k8s/overlays/local --load-restrictor LoadRestrictionsNone
./gradlew :tools:kubernetes-tests:manifestTest
```

Use the pinned linux/amd64 platform digests. Inspect them with
`docker buildx imagetools inspect repository@sha256:platform-digest`.
The Collector image is shell-free; use `/otelcol validate
--config=/etc/otelcol/collector.yml` and Prometheus's `promtool check config`
against their respective mounted configurations.

Java metrics retain native Prometheus scrape endpoints: Gateway
`/prometheus`, Risk, Account, Persistence and Query `/actuator/prometheus`,
and Unified Market Data `/metrics` on its internal 9108 Service.
Matching sends metrics via OTLP/HTTP to the Collector on 4318; Prometheus
scrapes its exporter on 8889. All seven business runtimes send traces to
the Collector, which forwards traces to Tempo on 4317.

The Collector expires metric series after 30 seconds without new export.
Use per-partition series presence, source observation age and runtime flags
together. Collector scrape availability does not establish owner freshness.
The local contiguous completed offset is not broker committed-next; -1
means unknown. Keep authoritative status JSON, Kafka, PostgreSQL, Lease,
FIX and admission audit as independent business oracles.

For an explicitly authorized, run-owned namespace, inspect diagnostics via
operator-local port forwards:

```sh
kubectl --kubeconfig "$OWNED_KUBECONFIG" --context "$OWNED_CONTEXT" \
  -n "$OWNED_NAMESPACE" port-forward service/simplematch-prometheus 9090:9090
kubectl --kubeconfig "$OWNED_KUBECONFIG" --context "$OWNED_CONTEXT" \
  -n "$OWNED_NAMESPACE" port-forward service/simplematch-grafana 3000:3000
```

Prometheus targets are at `http://127.0.0.1:9090/targets`. Grafana Explore
provides Prometheus and Tempo queries at `http://127.0.0.1:3000/`.
Grafana's anonymous Viewer access must remain internal or loopback-only.
Inspect synchronous Gateway–Risk–Account traces independently of Native
recovery root spans; do not infer an asynchronous Kafka parent.

Diagnostic deployments have resource bounds, short retention, no
ServiceAccount token or business storage credentials, and restricted network
peers and ports. Kubelet acquires their images; business startup does not wait
for diagnostics readiness. Manifest validation is not deployed network,
workload or failure-isolation proof. The shared Local scenario must obtain
positive evidence before its single owned-stack outage; report missing
diagnostic evidence separately from business outcomes. Never apply to a
foreign or protected canonical cluster or reset authoritative state for
diagnostics. Clean up only resources owned by the selected run.
