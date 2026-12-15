# Matching ingress and recovery boundary

ADR-0018 accepts five fixed Matching owners, each with up to 400 Order Books.
This describes the target, not evidence of completed global retirement or certification.
StatefulSet ordinal N owns
`matching.commands` partition N and publishes to `matching.events` partition N. Kubernetes
configuration supplies the ordinal/partition, but the native domain boundary accepts only a valid
`PartitionOwnershipPermit`; it does not depend on Kubernetes API types.

Before polling, replaying, or publishing, a pod must:

1. load and validate the final daily Market Reference Artifact;
2. acquire its partition Lease and obtain an ownership permit;
3. locate and replay the retained Open Barrier for the same trading session; and
4. catch up to an acceptable contiguous Kafka watermark before becoming Ready.

The pod self-fences ingress, the single-writer core, and the publisher when Lease renewal cannot be
confirmed for five seconds. A replacement must wait for ownership, replay the same ordered command
stream, and reach the accepted lag/readiness gate. Commands and cancellations remain retained in
Kafka while that partition is unavailable; they are never rerouted to another Matching instance.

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
decoding, event encoding, direct-partition replay coordination, and the ownership-permit seam.
`LeaseFencedPartitionOwnershipPermit` contains only holder identity, partition, trading-session,
and monotonic-time facts. An infrastructure adapter supplies those facts from Kubernetes Lease
observations; the core remains unaware of Kubernetes API types. Once Lease renewal is uncertain for
five seconds, the permit self-fences and the runtime leaves queued input and pending output intact
for a replacement replay.

Require current-source runtime, readiness, Lease, replay, Kafka, and run-owned
cleanup evidence before claiming complete Local certification.

## Ownership and durability

每個 ordinal 只處理其固定
`matching.commands` partition；Lease permit、Open Barrier、
兩條 SPSC、單 writer、確定性輸出及連續 input completion 是核心契約。
Matching 將完整 outputs 與 source next offset 原子提交於同一 Kafka transaction，與 downstream
「PostgreSQL commit 先於來源 Kafka ACK」是不同的持久化順序，不可混用。

C++、Java caller、每日 Artifact 與測試須使用 5 owners × 400 books。
Local 驗收須證明 Lease fencing、Kafka 重播、source identity、故障恢復與 cleanup。
ADR-0019 的 PG fresh install 不取代 Kafka Matching command journal。
權威來源：`matching-engine/src/`、`deploy/k8s/overlays/local/`、
[Local runbook](../../../docs/verification/local-production-like-certification.md)、ADR-0018/0019。
