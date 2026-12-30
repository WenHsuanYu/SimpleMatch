# Matching Kafka durability profile — Local

The executable Local topic ownership is defined by
[`deploy/k8s/components/local-infra/kafka-kraft.yaml`](../../deploy/k8s/components/local-infra/kafka-kraft.yaml)
and the [base platform config](../../deploy/k8s/base/platform.yaml).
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
Static `:tests:kubernetes:manifestTest` does **not** certify ISR health, available capacity,
producer acknowledgements, durable persistence or a live outage scenario.
If fewer than two in-sync replicas remain, writes must fail closed rather than
silently weakening the durability contract.

For external production promotion, size storage against the actual 30-day
replicated workload with 30% usable disk headroom per broker and across the
cluster. This is a promotion requirement, not an additional Local gate.

Do not operate the canonical cluster or registry during verification. Apply the current Local acceptance policy and required integration and cleanup gates.
