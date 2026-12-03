# Unified Market Data owner (Local transition)

The `unified-market-data` Gradle project owns the separate
`unified_market_data` PostgreSQL Flyway history and V1 source-backed state.
Its migration has five domain tables and does not create legacy Projection
Outbox tables. A privileged bootstrap must pre-provision the schema; Flyway
and the application runtime use different restricted principals.

The root Gradle aliases `unifiedMarketDataFlywayInfo`,
`unifiedMarketDataFlywayMigrate` and `unifiedMarketDataFlywayValidate`
use the same convention as other owners. For migration credentials use the
owner-scoped `UNIFIED_MARKET_DATA_FLYWAY_*` environment variables.
The module's PostgreSQL tests exercise fresh V1 and actual restricted
runtime grants with independently authenticated connections. Its scoped
runtime policy denies deletion of the immutable source Inbox and partition
progress; Local deployed grants remain subject to the #285 startup gate.

The module also owns `JdbcUnifiedSourceLedger`, the minimal durable source
adapter. Its `append(Connection, SourceRecord)` never commits its caller-owned
PostgreSQL transaction: the source Inbox and progress must commit atomically
with any downstream Book/latest-Snapshot mutation. Only a result of
`APPENDED` permits applying a new business effect. Physical or business
replays remain durably accounted for without double application.
`checkpoint(Connection, partition)` independently scans and verifies the
entire retained Inbox prefix before cold-start/rebalance recovery; it checks
both the original rolling `prefix_sha256` (EventID + payload SHA-256) and
`source_provenance_sha256` (those fields plus the big-endian eight-byte
`source_input_offset`). Both are persisted atomically with the progress
row. The check fails closed when no generation exists. Hot appends serialize
through the existing partition-zero progress row and check the immutable
generation in READ COMMITTED, not a quadratic replay of the complete Inbox.
Cold retained-history snapshots use a consistent REPEATABLE READ view without
requiring a generation UPDATE grant. The restricted Runtime has only
SELECT/INSERT on generation, and cannot rewrite pinned Kafka topic identity.

The bounded `KafkaRetainedSourceVerifier.verify` startup slice proves the
physical five-partition `matching.commands` and `matching.events` topology,
the actual first retained Open Barrier on each command partition, canonical
command keys, session, artifact, routing and Matching image digest. Later
commands may already exist. For now every event partition must have an empty
retained log with beginning/end offset zero: any source event, truncated
barrier or inconsistent identity fails closed rather than inventing a seek.
`pinVerifiedGeneration(Connection, VerifiedSourceBoundary)` runs only after
Kafka verification completes and atomically persists the complete source
identity (including `matching_image_digest`, both broker-owned Kafka topic
instance IDs and a SHA-256 of all five raw Open Barrier keys and payloads in
physical partition order) and five zero checkpoints in a
caller-owned PostgreSQL transaction. Neither verifier nor pin commits a Kafka
offset; Kafka scanning never holds a PostgreSQL lock. Fresh pin transactions
bound PostgreSQL lock, statement and transaction waits to 2s, 5s and 10s,
respectively; a contended generation INSERT rolls back without a partial pin.
The source ledger's real
PostgreSQL tests cover replay, generation, corruption, rollback and a separately
authenticated non-owner Runtime principal.

The source-only `KafkaRetainedHistoryVerifier.verify` cold/rebalance preflight
requires an existing durable generation with both original Kafka topic IDs,
the ordered five-Barrier fingerprint, and all five independently audited
PostgreSQL Inbox/dual-SHA checkpoints. It closes its short PostgreSQL
transaction before scanning physical `matching.events` offsets `0..E`, verifies
the exact raw Kafka key/EventID/protobuf SHA-256, session/artifact/routing and
the big-endian `source_input_offset` rolling provenance, and reconciles the
committed prefix at each PostgreSQL expected-next `N <= E`. A valid suffix
after `N` is only uncommitted-to-PG Kafka backlog, never an adopted checkpoint
or completed Book transition. The preflight closes its Kafka consumer without
an ACK and rechecks both broker topic instances/retention and a fresh short
PostgreSQL source snapshot before declaring success. The original empty-only
pinning API remains fail-closed for every nonempty event history.

For the offline operator rebuild, the same history verifier can now capture
all verified records through the five observed end offsets in a private
temporary replay file with an explicit byte budget. The capture retains original
Kafka CreateTime, key, value and physical offset; a SHA-256 over the encoded
records detects changes during replay. It also returns the original PG
checkpoint proof and full retained dual digests. Failed verification or
budget exhaustion removes the temporary capture. No Kafka group offset or PG
state is modified by capture. Replaying this file must use a rollback-capable
transaction because integrity is checked through the end of the replay.
`UnifiedGenerationRebuild` composes that capture with an offline transaction:
the dedicated migrator holds the physical admission session through capture,
rechecks the original generation and all five checkpoints under the writer
mutex, replaces only the five Unified tables, and uses the same validated Book
application to reconstruct the retained records. It audits both digests and
the offsets for all five partitions and closes the capture before committing.
The ordinary Runtime principal cannot invoke this maintenance transaction.
The internal rebuild method accepts a positive offline transaction timeout,
separate from the source proof timeout and capture byte budget. PostgreSQL transaction and
statement timeouts enforce that budget server-side, with a two-second lock
timeout (or the shorter transaction limit). Each cold PostgreSQL source audit
uses the supplied source proof timeout as its own transaction limit; the full
Kafka/PG proof comprises multiple bounded operations, not one global deadline.
Timeout rolls back the replacement; the caller must inspect durable state if
the commit outcome is uncertain. The integration test uses a one-second fault
budget and a 30-second normal rebuild budget, not a calibrated deployment SLO.
`UnifiedMarketDataRuntime.quiesceForRebuild` separately requires successful
termination of its Kafka reader, gRPC transport, and owned subscriber terminal
callbacks. Cancellation retains the subscriber slot until that callback returns.
The bounded shutdown rejects source or cleanup failures. Runtime startup now
also takes a database-scoped PostgreSQL advisory lock on a dedicated physical
session, before source proof or listener startup. Other cooperating runtimes,
including those using another Kafka group, are refused while it is held. The
runtime checks session liveness before opening the listener and each poll, and
retains ownership through reader/transport shutdown. Losing the session fails
the runtime; this is not evidence that every disconnected process has already
terminated its streams. Operator-controlled replacement must still hold
exclusive maintenance admission and establish actual old-process termination
before mutation. The component integration test stops its known runtime,
rebuilds committed history plus retained backlog, reconnects through mTLS,
and proves a late semantic failure rolls back the entire replacement. Existing
consumer offsets and a separate sentinel group's offsets remain unchanged.
This is component evidence, not a deployed maintenance procedure. The existing
`installDist` executable now has one Local offline subcommand:

```sh
/app/bin/unified-market-data rebuild
```

It requires the already-provisioned Local source identity environment from the
runtime manifest (no gRPC TLS paths are needed for offline use), but uses the
**separate** `unified-market-data-migrator-secrets` PostgreSQL DSN, never the
runtime Secret. The run-owned #285 caller also injects the existing bootstrap
attestation fields `SIMPLEMATCH_BOOTSTRAP_RUN_ID`,
`SIMPLEMATCH_BOOTSTRAP_DATABASE` and `SIMPLEMATCH_BOOTSTRAP_SYSTEM_IDENTIFIER`
from its independently verified run receipt, **not from the DSN**. The command
compares that identity against `simplematch_run_<uuid>` and the real PostgreSQL
instance, exact non-superuser migrator permissions, persisted generation,
session/artifact/routing version and Matching image before prompting. It displays
the selected database, PostgreSQL system identifier and old generation without
printing credentials. The operator confirms by entering the displayed
`rebuild <database> <system-identifier> <old-generation-uuid>` line. There are no independent
operator-supplied proof timeout, transaction timeout or byte-limit flags.
Local defaults are a 30-second timeout per source proof operation, a 2-minute
PostgreSQL rebuild transaction bound and a private 64 MiB captured-history disk
budget; limits fail closed when exceeded and are not yet capacity-calibrated for
the full five-owner workload. Successful completion reports the actual captured
record count, encoded bytes, proof/replay elapsed and **new generation UUID**,
only after the PostgreSQL commit, admission release and capture cleanup succeed.
If operator output fails before confirmation the operation is rejected; if output
fails after commit, the process exits unsuccessfully and requires durable inspection
before retry. This is not an automatic rollback of an already committed rebuild.

**Mandatory external prerequisite:** this Java subcommand does **not** stop
Kubernetes, prove process/stream exit, hold a controller at zero replicas, publish
the replacement generation to ConfigMap, or restart a Pod. The operator must
establish those conditions with the future run-owned #285/#268 deployment procedure
**before invocation** and keep starts excluded until the new generation is
published. Merely confirming the prompt or observing a released advisory lock
does not prove quiescence. Any failure or uncertain commit requires durable
inspection and leaves the deployment stopped; never reset critical Kafka offsets.

The plain Java application uses one PostgreSQL physical DataSource from the
canonical DSN for both its bounded Hikari pool and the independent ownership
session. The runtime derives that session from the pool's underlying source;
callers cannot supply an unrelated second database or a pooled lock session.
JDBC URL query credentials retain pgjdbc's precedence over URI userinfo.
The live startup tests exercise this production pool with the dedicated
restricted Runtime login, including URI/JDBC connection forms. The pool
checkout timeout is not a driver connect/socket or SQL transaction timeout.

`UnifiedSourceStartup.verifyOrPin` composes these proofs: on a fresh database
it proves five retained Open Barriers and empty event partitions before
atomically pinning generation and zero progress. On restart it requires the
same durable generation and Matching image, then verifies retained Kafka
history against PostgreSQL. A missing generation with nonempty Kafka events
cannot adopt a new baseline; neither path commits a Kafka offset.

The UMD-02/03 Book slice is `UnifiedBookApplication`. Its public
`validate(ConsumerRecord<byte[], byte[]>, pinnedGeneration)` requires the
retained `matching.events` Kafka record's immutable `CreateTime`, parses and
validates final Matching Event wire identity, five-partition Kafka transport,
and pinned session/artifact/route **before** PostgreSQL work. Rebuild must
re-read the same retained records and timestamps, not sample replay wall time.
Its `apply(callerTransaction, validatedBookSource)` appends exact physical
source bytes; on `APPENDED` applies `ORDER_RESTED`, `TRADE_EXECUTED`,
`ORDER_CANCELLED` or `ORDER_EXPIRED` to the
Book. A resting order below the fifth level remains durable without publication.
Maker trades require matching account, generation, instrument, side, maker
price and exact pre-fill leaves; takers never enter the Book through a trade.
Each trade updates last price/quantity and produces a complete five-level
protobuf Snapshot even if visible Book levels do not otherwise change.
The instrument sequence increases once per visible change; the original Kafka
record timestamp supplies the snapshot's generated time. Aggregate price-level
quantities outside signed 64-bit range fail closed instead of narrowing silently.
User-requested cancellation and session expiry delete only a matching durable
Book order (account, generation, instrument, side, exact pre-terminal leaves).
An IOC remainder or unfilled FOK was never resting: its validated source
advances Inbox/progress without deleting the Book or publishing a synthetic
Snapshot; a conflicting resident order fails closed. Terminal Book removals
below the public fifth level do not advance instrument sequence.
The caller owns the single transaction and must commit before exposing the
returned view. Physical/business replays do not modify the Book or latest.
The `UnifiedSourceDelivery` module owns the PostgreSQL transaction and invokes
Kafka ACK only after a successful commit. SQL or Book failures roll back all
effects and never ACK; PG commit followed by ACK failure retains durable progress,
so replay is idempotent. Each PostgreSQL 18 transaction uses `SET LOCAL`
`lock_timeout=2s`, `statement_timeout=5s` and `transaction_timeout=10s`.
A contended global progress row fails closed without ACK (SQLSTATE `55P03`);
the timeouts do not alter the pooled connection's session defaults.
`UnifiedKafkaSourceReader` provides a single-threaded
Kafka consumer-group polling interface with automatic Kafka commits disabled.
Every partition assignment first verifies retained source history, reads durable
PostgreSQL progress and explicitly seeks those physical offsets. The reader
commits the Kafka offset of each delivered record only after PostgreSQL commit;
any source proof, delivery or commit failure requires closing and restarting the
reader. Isolated Kafka 4.4.0 and PostgreSQL 18.4 tests cover a process-loss
window between those commits and a subsequent event without duplication.

The new source-backed gRPC interface retains
`MarketDataService.SubscribeMarketDataSnapshots` and its complete
`MarketDataSnapshot` wire. `UnifiedCommittedSnapshots` reads a single
PostgreSQL-committed view, rejecting stale generations or mismatched persisted
EventID, Kafka partition, offset, observation time, instrument or sequence.
`UnifiedCommittedSnapshots` bounds each JDBC bootstrap query to 2 seconds;
a blocked database read fails closed rather than retaining a subscriber indefinitely.
`UnifiedSnapshotSubscriptions` registers subscribers before loading that view,
then drains bounded live queues with per-instrument sequence de-duplication.
It isolates slow streams and delivers gRPC callbacks on subscriber-owned virtual
threads; publication from the Kafka reader is a nonblocking queue attempt
after the PostgreSQL commit but before Kafka ACK, not client network I/O on
the source thread. If fan-out fails, the source still attempts the Kafka ACK
and then fails closed. If both fail, the Kafka ACK error remains primary and
the publication error is suppressed; the committed Book remains replay-safe.
A fatal source-reader or Kafka commit error closes all active
subscriptions **with an error**, preventing silently stale live streams after
a PG commit but failed Kafka ACK; reconnect must load the PG-committed latest
again. True PG, deterministic race handoff, slow-subscriber and actual gRPC
loopback tests cover these narrow interfaces.

`UnifiedMarketDataGrpcServer.start` adds a callable mutual-TLS-only listener
lifecycle. It requires a server certificate, private key, and trusted client
CA; authenticated client certificates are mandatory. Its shutdown terminates
subscriptions. A disposable loopback test verifies the existing RPC over
authenticated TLS and rejects anonymous, untrusted-certificate and plaintext
clients. There is no
plaintext runtime fallback.

`UnifiedMarketDataRuntime.start` now owns a continuously polling single-threaded
Kafka reader and mTLS listener. It only exposes the public socket after
verifying all five assigned partitions and the durable Kafka/PG history.
Source preparation buffers the first bounded Kafka poll batch without writing
PostgreSQL or acknowledging Kafka. The listener must bind with mutual TLS before
that batch can be applied. A missing certificate or unavailable gRPC port cannot
consume or acknowledge existing source backlog.
Partition revocation or partial ownership fails closed, closes active streams
with an error and terminates the runtime; a second consumer cannot silently
divide the five-partition writer. Its caller owns the restricted PostgreSQL
DataSource and must call `awaitTermination` to propagate fatal reader failures.
An isolated Kafka/PG/TLS integration test also verifies startup without Open
Barriers cannot open the listener. Early cancellation is exercised against
live Kafka proof; a separate Kafka/PG regression proves that fresh generation
pinning under a blocked PostgreSQL INSERT fails within a bounded lock wait,
rolls back and succeeds on retry. The cold PostgreSQL history snapshot also
uses a transaction-local 2-second lock timeout; an exclusive lock on partition
progress is rejected without changing durable history and the read succeeds
after unlock. This bounds lock acquisition, not total Inbox scan duration or
network failure, and does not certify full runtime startup cancellation.

`UnifiedMarketDataApplication` is the Local-only executable entry point
(Gradle `application` distribution). It requires `SPRING_PROFILES_ACTIVE=local`,
`SIMPLEMATCH_POSTGRES_DSN` for the dedicated
`unified_market_data_runtime` principal, and an explicit generation/session
identity from `SIMPLEMATCH_UNIFIED_GENERATION_ID`,
`SIMPLEMATCH_TRADING_SESSION_ID`, `SIMPLEMATCH_TRADING_DAY`,
`SIMPLEMATCH_MARKET_REFERENCE_SHA256`,
`SIMPLEMATCH_ROUTING_ALGORITHM_VERSION` and
`SIMPLEMATCH_MATCHING_IMAGE_DIGEST`. The generation ID must remain stable
across ordinary restarts. Kafka configuration is supplied by
`SIMPLEMATCH_UNIFIED_KAFKA_BOOTSTRAP` and
`SIMPLEMATCH_UNIFIED_KAFKA_GROUP_ID`; the public port comes from
`SIMPLEMATCH_UNIFIED_GRPC_PORT`. The process requires
`SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED=true` with the existing
`SIMPLEMATCH_GRPC_SECURITY_CERTIFICATE_PATH`,
`SIMPLEMATCH_GRPC_SECURITY_PRIVATE_KEY_PATH` and
`SIMPLEMATCH_GRPC_SECURITY_TRUST_CERTIFICATE_PATH` values.
The process never migrates a database; it verifies both session and current
PostgreSQL principals, uses a bounded four-connection Hikari pool, and exits
on a fatal source error rather than keeping the gRPC listener alive.

The separate Local manifest candidate defines a dedicated Deployment, Service,
ServiceAccount and restricted Flyway Job under
`deploy/k8s/overlays/local/`. `Dockerfile.unified-market-data` builds the
Java 25 `installDist` application; the Local image inventory and manifest
cutover remain part of the unfinished #284/#285 integration. The candidate Pod
never mounts a Kubernetes API token and uses TCP readiness
and startup probes on port 50053, which is bound only after the retained-source
proof and mTLS server startup; TCP is **not** independent proof of certificate
authorization or continuous Kafka health.

The operator must independently provision `unified-market-data-secrets`
(`postgres_dsn` authenticated as **unified_market_data_runtime**),
`unified-market-data-migrator-secrets` (`postgres_dsn` authenticated as
the **distinct** schema migrator), and `unified-market-data-grpc-tls`
(`tls.crt`, `tls.key`, `ca.crt`). Never reuse Projection or database
owner credentials. The non-deployed
`deploy/k8s/overlays/local/unified-market-data-source-config.example.yaml`
names the required immutable `unified-market-data-source-config` keys:
`generation_id`, `market_reference_sha256`, and
`routing_algorithm_version`. The existing `matching-session-config`
must also contain verified trading-session ID, trading day and Matching image
digest. Missing keys, Secrets or certificates block Pod startup; the
application then independently checks the PostgreSQL session principal and
retained-source generation. Do not invent generation, source hash or image
identity from runtime wall time.

The candidate manifest is **not** yet deployed in the shared Local runtime.
The #282 offline rebuild command and real Kafka/PostgreSQL/gRPC integration
proof are implemented; deployed restricted-principal provisioning,
migration/grant ordering, controller stop/rebuild/start orchestration and
full Local certification remain #285/#268/#286 gates. The cold verifier is
finite proof, not a continuously held Kafka lease.
The current `RiskCommandDeployment` legacy fixture shares a privileged
PostgreSQL DSN among owners; its resting-buy verification now refuses UMD
**during preflight, before kind creation**, rather than distribute that DSN
or claim an untested deployment. #285 must replace the refusal with
run-owned restricted principals, independently verified grants, immutable
source identity and client/server mTLS, then validate the actual five-partition
Matching/Kafka topology. An isolated source manifest and a dry-run image
build do not supply those runtime requirements.
No one may infer those gates passed from rendered manifests.
The legacy `marketDataProjectionFlywayMigrate` alias is retained until
the old Projection is retired safely.
