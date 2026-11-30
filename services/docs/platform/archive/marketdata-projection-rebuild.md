# Market-data projection replay

> **Scope: retained legacy implementation only.** ADR-0015 replaces the Local
> Kafka group-offset-reset/CDC/Redis procedure. ADR-0018 also retires this
> architecture from the accepted project-wide target. Its source retirement is not certified.
> For Local Unified use [Unified Market Data recovery and rebuild](../unified-market-data-local.md).
> Never reset the Unified source consumer group's offsets or apply the legacy
> endpoint to Unified PostgreSQL state.

`market-data-projection` is rebuildable; its PostgreSQL rows and Redis materialization are not
trading authority. A replay must reset the projection-owned state and the `matching.events`
consumer group as one operator procedure. Do not delete Matching, Persistence, Account, or
QuickFIX state to repair this read model.

For the Local same-history rebuild (ADR-0013), preserve every committed Market Data outbox
intent, including records not yet delivered by CDC. Reconstruct the inbox,
book, latest view and source progress from the same retained Matching history. Reuse the
original event identity, topic, key, payload and generation timestamp when an intent exists.
The intent also retains the exact source payload SHA-256 so changes invisible in the top-five
snapshot cannot silently alter the rebuilt order book. A conflicting source or business
snapshot stops that projection write. The new source-hash migration assumes a fresh Local
outbox; it does not invent a hash for older rows.
The Redis repair payload also uses the original stored snapshot bytes. The rebuild must not
create a second publication of already delivered records solely to trigger subscriber updates.
The Streamer bootstraps a reconnecting subscription from its own durable latest snapshot set
(#249), rather than republishing already delivered intents. End-to-end same-history replay
convergence remains #253 acceptance.

The Local CDC design removes application publication markers and polling. Connector offsets
and the PostgreSQL replication slot belong to the separate publication path. Do not reset them
as part of a projection rebuild. Start a fresh projection only after establishing the CDC
capture boundary, and keep automatic outbox cleanup disabled until a durable delivery
watermark and safe retention boundary are established. Normal checkpoint recovery and
lost-slot recovery have separate acceptance requirements (#250 and #251).

## Local CDC recovery with an intact slot

Publication recovery does not require projection replay. Preserve the projection-owned state,
all committed outbox intents, the connector configuration and Connect internal topics. The
existing `market-data-projection-outbox` connector uses one source task, the
`market_data_projection_outbox` slot, the `dbz_market_data_projection_outbox` publication and
`snapshot.mode=no_data`. The latter establishes a fresh capture boundary; it is not a way to
recover missing historical WAL.

Before resuming an interrupted worker or broker, identify the affected Local environment and
record the last known source checkpoint and independently observed Kafka results. Use read-only
Connect status and offsets endpoints for the named connector, and inspect the slot in the owning
PostgreSQL database. Record the source partition and offset, `restart_lsn`,
`confirmed_flush_lsn`, `wal_status`, `invalidation_reason`, slot activity and replication state.
Compare PostgreSQL LSN values as `pg_lsn`, not lexicographically. A nonempty offset response or
RUNNING task alone is insufficient evidence of a usable streaming checkpoint.

Restore the failed broker or worker using the same owned configuration, group, internal topics,
database, slot and publication. Let the surviving worker acquire the task or the restarted
worker rejoin; do not recreate the connector merely to clear its status. A failed task requires
diagnosis of its actual error before restarting that task with the existing checkpoint. Check
broker leader and ISR recovery, task assignment, active slot and streaming replication state.
Verify that each advertised broker endpoint resolves to its intended broker from both Connect
workers; a host-side successful Kafka request does not establish internal endpoint identity.
The disposable RF3 fixture preserves broker addresses across process restarts to test broker
availability separately from endpoint reassignment. Do not infer that a deployed DNS or
address-change recovery path has been certified by that fixture.
Confirm checkpoint progress after publication of intents committed during the outage. Independently
consume Kafka and reconcile the retained intent identities, keys, exact payloads and partition
positions; accept identical retry records without counting them as new logical intents.

If the slot is missing or invalidated, retained WAL cannot satisfy the checkpoint, or the
source checkpoint cannot be established, stop this procedure and treat recovery as unresolved.
Use the controlled lost-slot recovery procedure below (#251). Do not delete the slot, reset
connector offsets, truncate outbox rows, reset the projection group or alter critical connectors
to make a recovery check pass. The focused #250 fixture is separate from
deployed Kubernetes recovery and measured resource protection (#252); do not infer an RTO or a
shared resource bound from its timeout.

## Controlled Local recovery after slot or WAL loss

This procedure changes capture generation, not projection history. It is not the normal restart
procedure. A new slot with `snapshot.mode=no_data` can reach streaming without delivering any
retained history; the real #251 negative control demonstrates this failure. The isolated RF3
fixture verifies recovery using `snapshot.mode=initial` on Debezium 3.6.0.Final. This is a
component-level procedure, not a deployed recovery certification.

1. Diagnose the unavailable original slot or WAL and record the connector configuration,
   durable source offsets, slot evidence and independently observed Kafka positions. Identify the
   exact Market Data owner; leave Risk and Account unchanged. Stop the original connector and
   verify that its task and replication session are absent. Retain its offsets and incident
   evidence. Deliberately dropping a slot belongs only to the isolated fault test, not routine
   repair of a valid slot.
2. Fence every projection writer, including delayed retries, before establishing the retained
   intent set. Keep the fence across capture initialization, snapshot and reconciliation. The
   isolated fixture uses a PostgreSQL `SHARE` table lock on the Market Data outbox and verifies
   that a separate `ROW EXCLUSIVE NOWAIT` lock contender receives SQLSTATE `55P03`. An operator
   must also prevent automatic restart or registration of the old publisher. Retain the original
   outbox, projection state and input progress.
3. Establish a separately named recovery connector, source partition identity and replication
   slot, with the original Market Data publication, EventRouter mapping and destination topic.
   Use a verified consistent snapshot-to-streaming capture boundary, not an arbitrary offset
   reset. Keep the old generation stopped and its offsets unchanged. The verified fixture uses
   `snapshot.mode=initial` with the pinned Debezium version, not a change to the canonical fresh
   startup configuration.
4. Reconcile the complete retained intent set against independent Kafka observations after the
   old output boundary. Require original identity, key, payload bytes and routing, including
   exact overlap of previously published records. A duplicate or stale replay does not create a
   new business version. Require snapshot completion, active streaming and exclusive capture
   ownership before releasing the writer fence. A source offset may not yet be flushed at this
   boundary; do not declare recovery complete. After release, require exact publication of new
   committed writes and a durable advancing checkpoint for the new capture generation.
5. Independently rescan every output partition through a bounded final end-offset vector; require
   complete logical coverage, exact record contents and normal first-delivery order outside the
   recovery interval. Stop and investigate if any retained intent is absent or conflicting, a
   boundary is unproved, the old generation resumes, or the new checkpoint is not established.
   Preserve all intents and evidence on failure. Record the selected active generation so a
   later restart does not register the obsolete publisher again.

No automatic slot deletion, offset reset or outbox cleanup is part of this procedure. Do not
reset the projection consumer group or rebuild projection state to repair CDC. The isolated
fixture cannot establish a deployed writer-fencing procedure, operational RTO, or protection
against shared-resource pressure; those require their own verification.

## Shared resource pressure (#252)

Treat the separate Connect group as a failure-domain boundary for tasks and checkpoints,
not a storage quota. All three logical slots can retain WAL written by any database writer.
Stopping the Market Data task or projection alone cannot prove the shared disk is protected.

Before any response, establish a healthy workload baseline and measure the interval between
samples. Record actual committed and independently observed Market Data intents, outbox row
count and total relation size, every slot's `restart_lsn`, `confirmed_flush_lsn`, validity and
activity, WAL segment inventory and bytes, and available bytes on the filesystem containing
PostgreSQL data. Compute retained WAL from the oldest relevant restart LSN, not the sum of
each slot's lag (which double-counts overlapping segments). Measure critical workload
progress, CPU and resident memory separately; container memory accounting and process RSS
are not equivalent. Recycled WAL files need not immediately increase filesystem free space.

Establish warning and action thresholds from the observed workload and allocation increments,
with reserved headroom for critical writers, checkpoint/recycling delay, and the response
interval. A measured small-fixture threshold is not a production capacity limit. If the next
bounded work interval cannot preserve that reserve, stop the experiment and preserve evidence.
Do not modify global PostgreSQL WAL settings or critical Connect configurations to force a
successful response.

With Market Data capture stopped, fence all noncritical writers and independently preserve the
immutable retained intent set. Continue observing critical progress and slot positions. A
`confirmed_flush_lsn` advance is insufficient to establish recycling until the associated
`restart_lsn` advances. If the Market Data slot continues to pin WAL, escalate the decision to
the authorized operator. Do not automatically drop a slot; a valid slot remains the normal
resume boundary. The disposable component fixture may explicitly simulate loss of its own
inactive Market Data slot after checking that critical slots no longer need the selected old
segment. Prove the segment is actually recyclable and the retained intents unchanged, then
use the controlled distinct-generation recovery above. An operational retirement of a valid
slot requires a separately authorized decision, exact identity, a verified writer fence and
complete retained-intent recovery; the fault test does not authorize it.

The component test exercises the actual Projection application service and the shared
PostgreSQL/Kafka/Connect transport, including synthetic Risk and Account outbox probes.
These probes are not public FIX admission, Matching, Persistence or Account business-flow
evidence. #252 remains incomplete until an isolated Local public-interface run proves
critical progress before, during and after the outage and protection response. Automatic
outbox cleanup remains disabled; a durable CDC delivery watermark and safe retention
boundary must be designed before cleanup is allowed.

## Same-history projection replay

Before a controlled Local reset, quiesce all projection writers, including delayed retry work,
and retain the original source history and partition routing. The reset endpoint stops only
the addressed listener; its response alone is not evidence that the other writers are stopped.
Use a fresh isolated Local test environment for a genuinely different history.

The reset HTTP adapter is disabled by default. Staging and production enable it only with the
`market-data-projection-secrets.rebuild_operator_token` Secret key. It is protected by the
`X-SimpleMatch-Projection-Token` header and only clears the projection-owned tables; it does not
change Kafka offsets.

**Historical procedure only — do not execute against current Local or shared
environments.** The following steps describe the retired legacy
Projection/Streamer design. They are retained for incident-history analysis,
not as a valid recovery path for the Local Unified service:

1. Call the reset endpoint while the `market-data-projection` Pod is running. The authenticated
   endpoint first stops its own `matching.events` listener, then clears the projection-owned
   PostgreSQL tables and Redis namespace. Keep `marketdata-streamer` isolated; it has a separate
   group.

   ```bash
   curl --fail-with-body --request POST \
     --header "X-SimpleMatch-Projection-Token: ${PROJECTION_REBUILD_TOKEN}" \
     "${PROJECTION_URL}/internal/market-data/rebuild"
   ```

2. Verify the projection listener is stopped and then reset only the projection group:

   The Kafka owner
   supplies the TLS/SASL command-properties file; do not print it:

   ```bash
   kafka-consumer-groups.sh \
     --bootstrap-server "${KAFKA_BOOTSTRAP_SERVER}" \
     --command-config /secure/kafka/matching-client.properties \
     --group market-data-projection \
     --topic matching.events \
     --reset-offsets --to-earliest --execute
   ```

3. Restore or restart the Deployment and wait for readiness. Verify the projection catches up without
   changing any critical consumer group, then verify that `marketdata.events` contains complete
   snapshots and that Redis converges from PostgreSQL.

The endpoint response proves only that the local reset transaction completed. Kafka offset reset,
source retention, replay boundary, and final convergence remain operator-owned evidence.

The former repository-owned deployment verification checked the legacy
Projection and Streamer alongside the public FIX path. The current Local
`RestingBuyKubernetesTest` instead selects Unified Market Data. The following
legacy command is **not** a current replay-certification entry and must not
be executed to recover the retired Projection/Streamer:

```bash
./gradlew verifyKubernetes -PkubernetesScenario=resting-buy \
  -PkubernetesMode=dedicated
```

The former run used the authenticated Projection reset, checked Kafka replay
and Redis repair, and restored the original Projection configuration. It also
checked public gRPC reconnection after Streamer replacement. Read the
[retained requirements](../../../../docs/verification/archive/runtime-market-data-projection-certification.md)
before using its evidence. This selected run is not the complete S5 P6 gate.
