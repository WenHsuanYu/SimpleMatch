# Kafka Verification Diagnostics

Use this guide when diagnosing Kafka verification failures or changing Kafka runtime options.

Preserve existing caller Kafka options. Host-side Native Memory Tracking is optional for investigating a specific failure, not a Local acceptance prerequisite:

```sh
export KAFKA_OPTS="${KAFKA_OPTS:-} -XX:NativeMemoryTracking=summary"
```

This expansion also works under `set -u` when `KAFKA_OPTS` was previously unset.
The host export does not propagate into Pods. Local Kafka brokers and critical
Connect verification containers do not require NMT or `jcmd`.

CDC containers receive caller-provided Kafka options unchanged when present.
NMT does not replace workload readiness, business assertions or native cleanup.

For current CDC publication verification, follow the
[CDC evidence layers](../verification/cdc-publication-verification.md#evidence-layers).
For complete Local acceptance, follow the
[certification runbook](../verification/local-production-like-certification.md#spec-level-acceptance-policy).
