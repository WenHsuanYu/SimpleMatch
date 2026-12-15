# Optional Local tracing (Solution B, #323)

This overlay composes the existing optional `../local-observability` overlay. It
does not change `../local`, the Kafka topology, the Matching Lease/PVC topology,
or any Gateway admission authority. It does not substitute for #325's actual
deployed business and fault evidence or #322's prerequisites.

Five Java services use Spring Boot's OpenTelemetry starter. Gateway, Risk, and
Account use explicit gRPC interceptors on their existing synchronous transports;
Query uses native HTTP observation and Persistence uses native Kafka listener
observation. Standalone Unified Market Data uses its own lifecycle-owned
native SDK and gRPC interceptor on the existing mTLS server. The ordinary
Local profile disables OTel and OTLP metrics export;
this overlay opts in with W3C trace propagation. No Java agent or second SDK is
installed. Source service identity is fixed and there are no order/account/FIX
fields, session identifiers, tokens, or IDs in explicit span attributes.

The single Collector accepts OTLP/HTTP on port 4318 and forwards only trace data
to the single monolithic Tempo on gRPC port 4317. Collector memory protection,
batching, retry duration, and queue length are bounded. Each Java exporter is
bounded by a 128-span queue, a 32-span batch, a short schedule, and timeouts.
Tempo retains at most two hours of data in its bounded Local emptyDir. Grafana
provides a read-only Tempo datasource and the existing Prometheus datasource.
All endpoints are internal ClusterIP services; access through an explicitly
authorized port-forward, not public ingress. Kubernetes NetworkPolicies restrict
Java-to-Collector, Collector-to-Tempo, and Grafana-to-Tempo traffic.

To verify the manifest without changing a cluster:

```sh
kubectl kustomize --load-restrictor LoadRestrictionsNone \
  deploy/k8s/overlays/local-tracing
```

For an authorized run, query Tempo in Grafana Explore by trace identifier, then
inspect the Gateway→Risk→Account client/server RPC spans and their per-stage
duration. The first span can be a Gateway Risk-client span: there is no claim
that the Native/Kafka asynchronous stream shares this synchronous trace tree.
Trace sampling and retention are diagnostics only, never a durable FIX, Kafka,
database, Lease, CDC, admission, or audit oracle.

Backend-down behavior must preserve business outcomes: missing or failed traces
must not pause/reopen the global Gateway gate, alter FIX/Risk admission, weaken
CDC backpressure, or change Account reservation durability. The JVM transport
regression covers propagation and failed export independently of a live service;
it does **not** certify actual five-owner Kubernetes NetworkPolicy or business
fault isolation. Those remain OPEN until authorized #325 acceptance
verifies them against the real Kafka/PG/FIX source authorities.

The telemetry-enabled scenario selects this composition through `../resting-buy`
and creates the five diagnostics deployments after the business services.
The kubelet acquires their pinned images; the verifier neither preloads them
nor waits for diagnostic readiness. The Risk-only scenario must not select telemetry. Use `:tools:kubernetes-tests:kubernetesTest -PkubernetesScenario=resting-buy
-PkubernetesTelemetry=true`.
This standalone overlay does not establish live acceptance.
No separate telemetry cluster is required.

Gate 4 checks the same 50-IOC workload using actual FIX replies, durable
business outcomes, source positions, and Matching fleet identities. Between
waves it only reads Gateway status and requires an unchanged admission audit;
normal load never authorizes an operator reopen. Memory estimates and sampling are not Local acceptance gates. Workload readiness and business outcomes remain required.

Use Prometheus queries and Grafana Explore to diagnose runtime freshness,
backlog, admission transitions and per-stage trace latency. Scrape freshness,
dashboard availability and trace correlation do not determine the business
verification result. Consult Kafka, PostgreSQL, FIX and the direct runtime
status endpoints for authoritative business and safety evidence.

After Gate 4, the existing witness scales the five run-owned diagnostics
deployments to zero, observes their Pods absent, and reuses the public FIX IOC
durable business oracle. It requires the Gateway to remain OPEN with an
unchanged admission audit. The stack remains stopped through the remaining
Query, Unified Market Data, and recovery assertions until owned-run cleanup.
This proves business independence from an unavailable diagnostics stack when
the scenario passes; it does not establish prior diagnostic health or trace
delivery. Use the existing native diagnostic interfaces to investigate those
separately. Deployed UMD tracing, Native SDK/export qualification and
infrastructure metrics remain distinct diagnostic work under #341.

The Collector distribution is shell-free. Its pinned linux/amd64 artifact
executes `/otelcol --version` and validates the mounted Collector configuration
with `/otelcol validate --config=/etc/otelcol/collector.yml`. Do not use a
generic shell probe for this image. Diagnostic image pulls and process
readiness are delegated to Kubernetes and are not business acceptance gates.
