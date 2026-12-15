# Query-service projection replay

`query-service` owns rebuildable PostgreSQL read models. Business reads use PostgreSQL directly;
Query is not trading authority.
A replay resets only query-owned reconstructible state and its Account consumer group; it
must not modify Matching, Persistence, Account, QuickFIX, or admission state.

The reset HTTP adapter is disabled by default. Enable it only for a controlled operator run with
`simplematch.query-service.rebuild.http-enabled=true` and an externally supplied
`simplematch.query-service.rebuild.operator-token`. The
`X-SimpleMatch-Query-Token` header protects the adapter.

The durable reset transaction has an explicit eight-second timeout; timeout or database failure
rolls back the PostgreSQL reset and fails the operation.

Use this bounded procedure:

1. Reduce `query-service` to one replica so one process owns both consumer groups. Call
   `POST /internal/query/rebuild` with the operator header. The adapter stops the Matching and
   Account listeners before one local transaction clears the query-owned PostgreSQL inbox,
   read models, Account checkpoints, and active Market Reference rows. Matching checkpoint
   offsets and event identities reset, but the retained Kafka topic identity stays pinned.
2. Rely on the adapter's synchronous listener stop and verify the original Matching topic retains its history
   beginning at zero. Its listener seeks from the reset PostgreSQL checkpoint regardless of
   Kafka group offsets; a changed topic identity or missing retained prefix fails closed.
   After the Account group becomes inactive, reset only `query-service-account-lifecycle`
   on `account.lifecycle` to its approved replay boundary and independently read back its
   committed offsets. Do not change any critical consumer group.
3. Restart `query-service`, wait for both groups to apply the captured visible source records,
   not Kafka transaction markers or aborted data, and verify the
   order, execution, account-summary, active-market-reference, and freshness responses against the
   pre-reset baseline.
4. Restore the original replica count and disable the reset adapter.

The endpoint response confirms the service-owned listener stop and reset transaction, not
completed replay. The Local scenario independently verifies Account reset/readback and final ACK,
Matching source pins and visible checkpoints, and replayed business responses. Matching ACK
is covered by the existing real-broker listener regression; the scenario does not repeat its
group-offset check. The runtime commit-before-ACK contract is unchanged.

The selected Jupiter scenario owns the source-bound, run-owned reset and replay:

```bash
./gradlew :tools:kubernetes-tests:kubernetesTest -PkubernetesScenario=resting-buy --no-daemon
```

This selected test creates its own disposable identities and uses a separate
operator credential. It checks that reader and operations credentials cannot
reset Query. It restores the original Query policy and replica count after
successful replay.
