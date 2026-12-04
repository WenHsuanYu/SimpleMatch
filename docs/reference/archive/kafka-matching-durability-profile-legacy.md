# Matching Kafka durability profile (historical 15-partition procedure)

The repository retains `config/kafka/matching-production.properties` for the older
Standard 15-partition, production-shaped Kafka profile. ADR-0018 accepts one five-owner
Matching target for all environments. The legacy profile and commands below are not
certification evidence for that target. The Local five-partition Kubernetes topology
uses its own manifest topic provisioning. Here, journal means the ordered Kafka topics
`matching.commands` and `matching.events`; it does not mean a local file or PVC fsync journal inside
the Matching hot path.
The retained 15-partition workload/capacity calculations and `--certify-production`
invocations later in this page are historical evidence contracts, **not** a
required certification path for current Local 5/400. The Local RF3/minISR2,
retention, resource-health and replay requirements still require evidence from
the current Local topology; do not infer PASS from the retained profile.

| Setting | Retained 15-partition profile |
| --- | ---: |
| Partitions per topic | 15 |
| Replication factor | 3 |
| Minimum ISR | 2 |
| Cleanup policy | `delete` |
| Retention | 2,592,000,000 ms (30 calendar days) |
| Automatic topic creation | disabled |
| Unclean leader election | disabled |
| Producer acknowledgement | `acks=all` + idempotence |
| Local RF3 durability gate | allowed |

The profile applies independently and exactly to `matching.commands` and `matching.events`. Neither topic is compacted. The record key is not an ownership mechanism: the artifact declares the numeric partition explicitly, and Matching ordinal N owns partition N.

## Retained legacy provisioning and verification

The commands in this section describe the former three-broker production-shaped profile.
Do not use them to configure or certify the accepted five-partition topology.
The `--certify-production` flag
is retained as a fail-closed assertion that the RF3 profile is selected; it does not claim that an
external production certification occurred.

~~~bash
bash scripts/provision-matching-topics.sh \
  --bootstrap-server localhost:19092,localhost:19093,localhost:19094 \
  --profile production \
  --broker-config-file "$SIMPLEMATCH_PRODUCTION_LIKE_EVIDENCE_DIR/kafka-fixture/broker.config.txt" \
  --producer-config-file scripts/testdata/matching-topic-profile/valid/matching.producer.config.txt \
  --capacity-evidence-file scripts/testdata/matching-topic-profile/valid/capacity.properties \
  --certify-production
~~~

For a Kafka listener that requires TLS/SASL, pass `--command-config` from a secure, uncommitted
file. It is an environment input and must never be printed or committed. The same option is
accepted by both scripts.

The local deployment must configure the broker safety properties before provisioning:

Set `SIMPLEMATCH_PRODUCTION_LIKE_EVIDENCE_DIR` to the exact retained certification run directory before these commands.

```bash
bash scripts/provision-matching-topics.sh \
  --bootstrap-server localhost:19092,localhost:19093,localhost:19094 \
  --profile production \
  --broker-config-file "$SIMPLEMATCH_PRODUCTION_LIKE_EVIDENCE_DIR/kafka-fixture/broker.config.txt" \
  --producer-config-file scripts/testdata/matching-topic-profile/valid/matching.producer.config.txt \
  --capacity-evidence-file scripts/testdata/matching-topic-profile/valid/capacity.properties \
  --certify-production
```

The broker-config file is a read-only effective configuration export when static broker properties are not returned by the Kafka CLI. It must include, at minimum:

```properties
auto.create.topics.enable=false
unclean.leader.election.enable=false
```

The provisioner creates the two topics with explicit partition, replication, cleanup, retention, and
minimum-ISR settings, then invokes the fail-closed validator. The validator checks every partition
description (including replica/ISR membership and leader state), exact topic configuration, effective
broker safety settings, producer requirements, and workload capacity evidence. It rejects a
single-broker profile or missing evidence when `--certify-production` is supplied.

For a no-write review of the generated Kafka CLI calls, pass the evidence files explicitly:

```bash
bash scripts/provision-matching-topics.sh \
  --bootstrap-server kafka:9092 --profile production \
  --producer-config-file scripts/testdata/matching-topic-profile/valid/matching.producer.config.txt \
  --capacity-evidence-file scripts/testdata/matching-topic-profile/valid/capacity.properties \
  --certify-production --dry-run
```

The separate one-broker Compose and dependency-test fixtures retain RF1 configurations for
development and CDC fault tests. They do not load a Matching deployment profile and cannot
satisfy the RF3 durability gate. The retired RF1 Matching deployment profile is unavailable
through either provisioning or validation script.

## Workload-based retention and disk evidence

The local gate records workload evidence after compression at the Kafka-record boundary. The
evidence file is a measured input to the validator, not a claim that an external cluster was
certified:

```properties
workload.commands.per.day=1000000
workload.events.per.day=1000000
workload.average.command.record.bytes=512
workload.average.event.record.bytes=768
capacity.broker.count=3
capacity.usable.cluster.bytes=200000000000
capacity.usable.broker.bytes=70000000000
```

`capacity.usable.broker.bytes` is the smallest usable budget among the three local brokers. The
profile supplies the 30-day retention and 30% headroom constants. The validator independently
computes:

```text
logicalBytesPerDay =
    commandsPerDay × averageCommandRecordBytes
  + eventsPerDay   × averageEventRecordBytes

replicatedThirtyDayBytes = logicalBytesPerDay × 30 × 3
requiredUsableClusterBytes = replicatedThirtyDayBytes / 0.70
requiredUsableBrokerBytes = logicalBytesPerDay × 30 / 0.70
```

The final division reserves 30% operational headroom for partition skew, index files, broker
rebalancing, and normal variance. The local check fails if either the cluster budget or the smallest
broker budget is below the independently calculated requirement. Missing, zero, non-numeric, or
replication-factor-mismatched evidence fails closed.

## Broker and ISR failure behavior

The validator models the local failure matrix from Kafka topic-describe output:

| Scenario | Expected local result |
| --- | --- |
| All three replicas and ISR members available | Valid |
| One broker unavailable, two ISR members remain, leader remains in ISR | Valid; the topic stays writable under `min.insync.replicas=2` |
| Two brokers unavailable, only one ISR member remains | Rejected; readiness fails closed |
| Leader is absent, outside the replica set, or outside the ISR | Rejected |
| ISR contains a broker outside the assigned replicas or duplicates a broker | Rejected |

These are repository-local fixture checks. A later environment owner may reuse the same validator
against a staged or production-shaped cluster, but that external activity is a promotion template,
not a completion condition for this project.

Alert immediately on under-replicated partitions, any ISR below 2, topic/profile drift, disabled idempotence or `acks!=all`, automatic topic creation, unclean election, or disk consumption beyond the certified headroom. Future Gateway admission automation consumes those signals in #135; this profile deliberately does not make a local shell script claim to pause live trading.

The owner retired the dedicated topic-fixture matrix in S4 on 2026-11-02.
The validator and provisioner remain available for actual operator and runtime use.
The earlier fixture outcomes above are historical, not a current matrix execution claim.
Use `./gradlew manifestCheck` for current rendered schemas and basic workload probes.
It does not certify RF/ISR, producer safety, capacity, or broker-loss behavior.
See the [S4 disposition](../../plans/archive/shell-test-reduction-s4.md) and the actual runtime verification entry points.

External cluster ownership, external credentials, and external production measurements remain
promotion-template inputs; they are not required to close this local issue.
