# Kafka Verification Diagnostics

Read this document before running any project verification involving Kafka.

**2026-12-09 owner amendment:** Local verification no longer requires
memory measurements or a separate memory-evidence gate. Preserve existing
caller Kafka options. Host-side Native Memory Tracking is optional when
investigating a specific failure, not a Local acceptance prerequisite:

```sh
export KAFKA_OPTS="${KAFKA_OPTS:-} -XX:NativeMemoryTracking=summary"
```

This expansion also works under `set -u` when `KAFKA_OPTS` was previously unset.
The host export does not propagate into Pods. Local Kafka brokers and critical
Connect verification containers do not require NMT or `jcmd`.

Mandatory RSS/cgroup/OOM measurements and memory attribution are retired.
Actual workload readiness, business assertions and native cleanup must still
succeed. Hosted workflows and CDC fixtures no longer force NMT. CDC containers
receive caller-provided Kafka options unchanged when present.
See [#310](https://github.com/WenHsuanYu/SimpleMatch/issues/310).

For current CDC publication verification, follow the
[CDC evidence layers](../verification/cdc-publication-verification.md#evidence-layers).
For complete Local acceptance, follow the
[certification runbook](../verification/local-production-like-certification.md#complete-local-verification).
