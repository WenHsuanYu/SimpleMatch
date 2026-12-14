# Kafka Verification Diagnostics

Read this document before running any project verification involving Kafka.

In the invoking shell, preserve existing Kafka options and enable host-side Native Memory Tracking:

```sh
export KAFKA_OPTS="${KAFKA_OPTS:-} -XX:NativeMemoryTracking=summary"
```

This expansion also works under `set -u` when `KAFKA_OPTS` was previously unset.
The host export does not propagate into Pods. Local Kafka brokers and critical
Connect verification containers do not require NMT or `jcmd`.

For Local memory acceptance, collect run-owned RSS, cgroup current, peak,
limits and OOM evidence together with resource-limit evidence. Fail closed if
core metrics are missing or inconsistent. Host-side NMT is a separate
diagnostic and cannot substitute for these metrics.

For current CDC publication verification, follow the
[CDC evidence layers](../verification/cdc-publication-verification.md#evidence-layers).
For complete Local acceptance, follow the
[certification runbook](../verification/local-production-like-certification.md#complete-local-verification).
