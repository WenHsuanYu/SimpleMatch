# ADR-0023: Use native Matching lifecycle and Kafka recovery

Status: Accepted target design (2026-12-18). R01 (#422), R02 (#423) and #425
are accepted. R03 lifecycle and complete Local L3 acceptance remain pending.

Trust normal StatefulSet/Kubelet lifecycle for fixed-partition process exclusivity
and Kafka for durable command history, transactional publication, producer fencing
and committed progress. Prefer safety over availability when predecessor termination
is unknown. Retire the custom Lease protocol, five-second self-fence, mandatory
handover drain and Matching PVC locator rather than replacing them with another
coordination or checkpoint mechanism.

## Decision

- Retain StatefulSet, fixed ordinals, manual assignment, one persistent transactional
  producer per process and a stable transactional ID per source partition. Use a
  single `matching-partition-consumer` group; offsets remain partition-specific.
  Matching needs no Kubernetes Lease, ownership RBAC, API token or recovery PVC.
- Explicitly initialize committed-next to zero for every partition only during
  authorized fresh-session provisioning of empty, correctly identified sources.
  Ordinary recovery never creates, resets or substitutes missing offsets. Set
  Broker `offsets.retention.minutes=129600` (90 days); retain the 30-day journal policy.
- SIGTERM stops new work and readiness and terminates resources; completion of
  pending commands is not a prerequisite to exit. SIGKILL and fatal producer
  errors use the same next-process recovery: initialize transactions, obtain a
  stable committed boundary C, verify retained history and pinned identities, replay
  exactly [0,C) from the verified offset-zero Open Barrier without publishing
  historical outputs, restore contiguous completion, seek to C and recheck
  the stable boundary before live processing. Explicit C = 0 awaits the Open Barrier.
  Never independently commit source progress or
  reinitialize a fenced producer in the same process.
  Ordinary shutdown does not perform Trading Session Close; its ordered business
  completion and finalization guarantees remain required.
- Accept reverse fencing as a temporary availability failure only if data safety
  holds. Exit irreversibly on fencing; use native restart/backoff. Do not force
  deletion, remove a Node object or apply out-of-service fencing while the
  predecessor may still be alive. No automatic cross-node takeover is required.
- Gateway admission remains based on fresh, consistent business readiness.
  Matching incarnation changes alone do not revoke OPEN; retain incarnation
  identity only where needed for observation consistency or diagnostics.
  Once admission pauses or interrupts, only explicit operator OPEN after
  authoritative reconciliation and readiness can restore it. Gateway restart
  never restores prior OPEN authorization.

## Consequences

The Local specification owns detailed acceptance. Retire obsolete runtime,
manifests, permissions and tests together when replacement evidence passes.
No migration, dual-write, fallback, extra checkpoint store, watcher, recovery
scheduler, or custom fencing protocol; ADR-0007 still protects ordinary recovery
and existing unowned development resources. Trust native supported contracts,
not arbitrary administrator mutations, storage loss or known protocol defects.

This decision supersedes Lease/PVC/drain requirements in ADR-0009, ADR-0010 and
ADR-0022, not their remaining routing, capacity, atomicity or business contracts.
R01's accepted shared-group transactions and explicit initialization do not
certify arbitrary delayed-RPC safety. The pinned Kafka 4.4.0/librdkafka 2.14.2
TV1 same-epoch delayed retry scenario family is deferred, nonblocking for the
current Local acceptance scope. A demonstrated data-safety gap blocks retirement;
do not infer full TV2 or arbitrary-fault certification or introduce a fault framework.
