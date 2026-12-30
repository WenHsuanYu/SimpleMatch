# Matching fleet recovery

This runbook applies to one fixed Phase 1 Matching partition. It preserves the rule that
`matching-N` owns only partition `N`; no operator action may reroute an instrument, add an intraday
order book, or let another ordinal consume that partition.
It describes the [ADR-0023](../../../docs/adr/0023-native-matching-lifecycle-and-kafka-recovery.md)
target; R03 and complete Local deployment acceptance remain pending.

## Preconditions

Confirm the approved artifact identity and trading-session ID before starting recovery.
Observe Gateway admission and critical dependency readiness. Healthy owner replacement alone
does not revoke OPEN. Unsafe or stale readiness follows the existing pause/interruption policy.
An operator may explicitly pause new orders when needed; cancels follow the Gateway state policy
and durably journaled commands wait for the affected partition to return.

The target cluster must support the StatefulSet pod-index label. A Matching Pod is Ready
only after it has the correct ordinal, artifact, verified recovery and acceptable
Kafka catch-up position. Matching has no local durable recovery locator.

## Normal restart

1. Record the affected ordinal, Pod UID, container incarnation, artifact identity, trading-session ID, and
   verified Kafka source identity and stable committed-next offset in `matching-partition-consumer`.
2. Use a normal deletion or rollout action for `matching-N`; preserve durable dependency data.
   Do not change the StatefulSet replica count or partition mapping. SIGTERM stops intake and
   readiness and terminates resources; committing pending commands is not required for exit.
   This does not perform Trading Session Close.
3. Wait for normal StatefulSet/Kubelet replacement at the same ordinal. Do not bypass the
   normal lifecycle if predecessor termination is unknown.
4. The replacement initializes transactions, verifies pinned source topology and
   session/artifact/routing/image/schema identities, the stable committed-next offset C
   and retained offset-zero Open Barrier for C > 0, and replays [0,C) without republishing
   historical outputs. It restores contiguous local completion, seeks to C and verifies the
   stable boundary again before catching up normally. Explicit C = 0 awaits the Open Barrier;
   missing or invalid offsets or retained history fail closed. Its readiness command succeeds
   only after recovery and the Open Barrier are valid.
5. Verify all owners and business readiness in the actual selected topology. If admission
   stayed OPEN, there is no reopen action. After actual pause/interruption or Gateway restart,
   only an explicit Gateway `open` after authoritative reconciliation and readiness may reopen.

SIGKILL, fencing and uncertain transaction outcomes use the same next-process recovery.
A terminal process never reinitializes its producer or resumes intake/publication; native
restart/backoff replaces it. Reverse fencing is acceptable only if data safety holds.
No bounded recovery time or arbitrary delayed-RPC safety is established.

## Prohibited force recovery

Do not use `kubectl delete pod matching-N --force --grace-period=0` as a normal restart operation.
Do not remove the Node object or apply out-of-service fencing while the predecessor may still
be alive. If a node is unreachable, use the cluster provider's node-isolation and control-plane
recovery procedure, keep admission fail-closed when readiness is unsafe, and preserve
Pod/container identity evidence. Elapsed time alone does not authorize takeover.

## Worker loss and local storage limitation

Matching needs no local recovery volume, but a same-ordinal Pod restart is **not**
cross-worker durable failover. Required dependency volumes using Kind's `local-path`
PV remain bound to their original workers through `nodeAffinity`; Kubernetes does
not replicate their bytes or reassign that affinity when a worker disappears.
A future isolated worker-drain, restart or permanent-removal acceptance must observe
actual Pod/container identities, relevant dependency PV/PVC affinity and the durable Kafka
source before trading reopens. No cross-node durable failover PASS is claimed.
