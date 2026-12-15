# Unified Market Data owner

The `unified-market-data` Gradle project owns the separate
`unified_market_data` PostgreSQL Flyway history and V1 source-backed state.
Its migration has five domain tables and does not create legacy Projection
Outbox tables. A privileged bootstrap must pre-provision the schema; Flyway
and the application runtime use different restricted principals.

Use the native Gradle tasks `:services:unified-market-data:flywayInfo`,
`:services:unified-market-data:flywayMigrate` and
`:services:unified-market-data:flywayValidate` with this owner's dedicated
`FLYWAY_URL`, `FLYWAY_USER` and `FLYWAY_PASSWORD` environment.
The module's PostgreSQL tests exercise fresh V1 and actual restricted
runtime grants with independently authenticated connections. Its scoped
runtime policy denies deletion of the immutable source Inbox and partition
progress; Local deployed grants remain subject to the #285 startup gate.

The standalone runtime supports optional diagnostics without Spring Boot or
Actuator. The Local observability overlay sets `SIMPLEMATCH_UMD_METRICS_PORT`
to expose the native Micrometer Prometheus registry at `/metrics` (process
uptime and gRPC server metrics). The Local tracing overlay additionally sets
`SIMPLEMATCH_UMD_OTLP_ENDPOINT` for the existing authenticated gRPC server's
W3C spans. The SDK uses a 128-span queue, 32-span batch, 500ms schedule, 1s
export timeout, and 200ms connection timeout. Metrics and trace resources are
owned by the application and closed after its source runtime; missing
configuration disables the respective diagnostic. A failed exporter or
metrics listener does not change source verification, publication, or ACK.
These signals are not
readiness or admission authority.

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

Runtime startup takes a database-scoped PostgreSQL advisory lock on a
dedicated physical session before source proof or listener startup. Other
cooperating runtimes, including a different Kafka group, are refused while
it is held. Check session liveness before opening the listener and each poll;
retain ownership through reader/transport shutdown. Losing the session
fails the runtime; this is not proof that every disconnected process
terminated its streams. Retain the bounded subscriber terminal callback
lifetime and shutdown failure behavior.

The current acceptance is ordinary restart with the existing durable
generation, complete retained-source proof, exact PostgreSQL commit before
Kafka ACK and reconnect/bootstrap. Same-session offline rebuild is not an
approved operator recovery path or required acceptance; remaining retirement
of that source interface belongs to #341. Do not invoke it as recovery.
An irrecoverable projection stays unavailable; a fresh isolated generation
requires separate authorization.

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
and pinned session/artifact/route **before** PostgreSQL work. Replay must re-read the same retained records and timestamps, not sample replay wall time.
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

### Target runtime design (not yet implemented)

Work is owned by [#341](https://github.com/WenHsuanYu/SimpleMatch/issues/341);
the UMD-06 requirement change is coordinated with #273/#268/#269.

Converge on Spring Boot, Spring Data JDBC and default HikariCP tuning.
Use native DataSource, transaction, Spring Kafka and Spring gRPC lifecycle
management over custom orchestration. Use explicit SQL for source, locking,
snapshot and replay contracts where aggregate persistence is not suitable.
Do not introduce repositories solely to wrap existing SQL. Preserve separate
runtime and Flyway migrator principals, verified source startup before public
gRPC, mTLS and commit-before-publication/ACK ordering. Retire same-session
offline full rebuild, its command, capture, maintenance admission, fixtures
and exclusive tests. Ordinary restart retains the generation and resumes from
the durable checkpoint; an irrecoverable projection remains unavailable.
Consolidate the duplicate startup and assignment retained-history scans at
the actual verified assignment boundary, subject to preserving source proof
and startup safety. Retain the initial Open Barrier and empty-source proof
before the first generation pin, and fresh proof on subsequent assignment.
Do not add a verification cache or separate proof receipt.
Retain the minimal native physical ownership session to exclude cooperating
runtimes even across Kafka groups. No second pool or generic ownership
framework is needed. A released lock alone does not prove old process or
stream termination. Use native gRPC
flow control and cancellation where they can replace custom streaming mechanics
without losing committed bootstrap handoff or slow-subscriber isolation.
Verify resource and failure budgets and actual startup/stop ordering with the
pinned Spring lifecycle APIs. Use focused regression evidence and the applicable L0-L3 acceptance level;
share compatible deployed backend evidence across related issues.
No implementation, gate wiring or deadline change is authorized by this
design review.

### Current implementation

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

Verify actual restricted runtime/migrator grants, immutable source identity, client/server mTLS and five-partition source continuity through applicable deployment and recovery acceptance. A cold retained-source proof is finite, not a continuously held Kafka lease.
