# Matching Kafka durability profile — Local

The executable Local topic ownership is defined by
[`deploy/k8s/kafka-kraft.yaml`](../../deploy/k8s/kafka-kraft.yaml)
and the [Local platform overlay](../../deploy/k8s/overlays/local/platform-config-patch.yaml).
The source topics `matching.commands` and `matching.events` each have **five
partitions**, with Matching ordinal `N` owning physical partition `N`.
The Kafka journal is not a local file or PVC fsync journal on the hot path.

| Contract | Current Local value |
| --- | --- |
| Topic partitions | 5 per topic |
| Replication factor | 3 |
| Minimum in-sync replicas | 2 |
| Cleanup | `delete`, never compaction |
| Retention | 2,592,000,000 ms (30 days) |
| Topic creation | Explicit, automatic creation disabled |
| Unclean leader election | Disabled |
| Producer durability | `acks=all` with idempotent publication |

The Kubernetes topic provisioner validates declared topic partition count,
replication factor and selected topic configuration. Effective broker-wide
settings and actual ISR/leader availability require separate runtime evidence;
source completeness, committed Kafka events, PostgreSQL consumer progress,
replay, headroom and broker-loss recovery require their own real verification.
Static `manifestCheck` does **not** certify ISR health, available capacity,
producer acknowledgements, durable persistence or a live outage scenario.
If fewer than two in-sync replicas remain, writes must fail closed rather than
silently weakening the durability contract.

The older
[15-partition provisioner procedure](archive/kafka-matching-durability-profile-legacy.md)
is retained only for traceability. Its `--profile production` and
`--certify-production` commands are not current Local acceptance steps.
Do not operate the canonical cluster or registry while executing disposable
verification. Complete Local approval requires a source-aligned `verifyAll`
run and all applicable integration/cleanup gates; it is not claimed here.
