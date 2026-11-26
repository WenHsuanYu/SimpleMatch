# Market-data projection replay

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
The durable streamer bootstrap and end-to-end replay acceptance are tracked by #249 and #253.

The Local CDC design removes application publication markers and polling. Connector offsets
and the PostgreSQL replication slot belong to the separate publication path. Do not reset them
as part of a projection rebuild. Start a fresh projection only after establishing the CDC
capture boundary, and keep automatic outbox cleanup disabled until a durable delivery
watermark and safe retention boundary are established. Normal checkpoint recovery and
lost-slot recovery have separate acceptance requirements (#250 and #251).

Before a controlled Local reset, quiesce all projection writers, including delayed retry work,
and retain the original source history and partition routing. The reset endpoint stops only
the addressed listener; its response alone is not evidence that the other writers are stopped.
Use a fresh isolated Local test environment for a genuinely different history.

The reset HTTP adapter is disabled by default. Staging and production enable it only with the
`market-data-projection-secrets.rebuild_operator_token` Secret key. It is protected by the
`X-SimpleMatch-Projection-Token` header and only clears the projection-owned tables; it does not
change Kafka offsets.

For a controlled replay:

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

The repository-owned deployment verification is now part of the retained
`RestingBuyKubernetesTest` Jupiter scenario. It verifies the projection and
streamer in the same run as the public FIX business flow. Run it only in a
supported, run-owned Kubernetes environment:

```bash
./gradlew verifyKubernetes -PkubernetesScenario=resting-buy \
  -PkubernetesMode=dedicated
```

The run uses the authenticated projection reset, checks Kafka replay and
Redis repair, and restores the original projection configuration. It also
checks public gRPC reconnection after streamer replacement. Read the
[retained requirements](../../../docs/verification/runtime-market-data-projection-certification.md)
before using its evidence. This selected run is not the complete S5 P6 gate.
