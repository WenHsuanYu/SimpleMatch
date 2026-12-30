# Matching ingress and recovery boundary

ADR-0022 selects five Local or fifteen Staging/Production Matching owners, with Artifact-derived Book counts.
[ADR-0023](../../../docs/adr/0023-native-matching-lifecycle-and-kafka-recovery.md) defines
the target lifecycle and recovery design; integrated acceptance remains pending.
StatefulSet ordinal N owns
`matching.commands` partition N and publishes to `matching.events` partition N. Kubernetes
configuration supplies the ordinal/partition. Normal StatefulSet/Kubelet lifecycle provides
process exclusivity; Kafka transactions provide a separate producer fencing boundary.
Manual partition assignment is not an exclusive lock.

Before processing live commands, a pod must:

1. load and validate the final daily Market Reference Artifact;
2. initialize transactions using the stable per-partition transactional ID;
3. verify stable committed-next, retained history and source identity, then replay the
   committed prefix from the offset-zero Open Barrier without republishing outputs
   (an explicitly initialized zero boundary has no committed prefix); and
4. seek to committed-next and become Ready only when business prerequisites hold.

Do not force-delete a Pod, delete a Node or apply out-of-service fencing while a predecessor
may still be alive. A fenced producer, unknown commit outcome or fatal error stops the process
irreversibly; the next process recovers through the same Kafka path. Commands and cancellations
remain retained in Kafka while that partition is unavailable; they are never rerouted to another
Matching instance.

## Hot-path shape

Kafka ingress decodes and validates each command before offering it to a preallocated SPSC input
ring. One pinned single-writer core owns all order books for the partition and writes deterministic
results to a preallocated output ring. Network, disk, PostgreSQL, Kubernetes, Kafka commits, and
post-warmup allocation remain outside the core.

The publisher uses idempotent production with `acks=all`. After all required produce
acknowledgements, one Kafka transaction atomically commits the complete outputs and
contiguous source next offset. Only confirmed commitment advances authoritative completion.
Aborted or uncommitted outputs are not visible to `read_committed` consumers.
An unknown outcome fails closed; recovery uses stable committed-next and deterministic replay.
Downstream durable inboxes remain independently idempotent.

## Native runtime boundary

The native runtime uses preallocated rings, deterministic order-book processing, command
decoding, event encoding and direct-partition replay coordination. SIGTERM stops intake and
withdraws readiness before terminating resources; pending commands need not commit before exit.
Ordinary restart recovers from Kafka's confirmed progress, without local durable recovery metadata.
Trading Session Close retains its separate business finalization contract.

Require current-source runtime, readiness, terminal producer behavior, replay, Kafka, and run-owned
cleanup evidence before claiming complete Local certification.

## Ownership and durability

每個 ordinal 只處理其固定
`matching.commands` partition；固定 transactional ID、Open Barrier、
兩條 SPSC、單 writer、確定性輸出及連續 input completion 是核心契約。
Matching 將完整 outputs 與 source next offset 原子提交於同一 Kafka transaction，與 downstream
「PostgreSQL commit 先於來源 Kafka ACK」是不同的持久化順序，不可混用。

C++、Java caller、每日 Artifact 與測試須使用一致的環境 topology；Book count 由 Artifact 決定。
Local 驗收須證明 terminal producer fencing、Kafka 重播、source identity、故障恢復與 cleanup。
ADR-0019 的 PG fresh install 不取代 Kafka Matching command journal。
權威來源：`matching-engine/src/`、`deploy/k8s/overlays/local/`、
[Local runbook](../../../docs/verification/local-production-like-certification.md)、ADR-0018/0019/0022/0023。
