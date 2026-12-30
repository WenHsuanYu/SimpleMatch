# Market Data owner

The `market-data-service` Gradle project owns the separate
`market_data` PostgreSQL Flyway history and source-backed state.
Its migration has five domain tables and does not create legacy Projection
Outbox tables. A privileged bootstrap must pre-provision the schema; Flyway
and the application runtime use different restricted principals.

Use the native Gradle tasks `:services:market-data-service:flywayInfo`,
`:services:market-data-service:flywayMigrate` and
`:services:market-data-service:flywayValidate` with this owner's dedicated
`FLYWAY_URL`, `FLYWAY_USER` and `FLYWAY_PASSWORD` environment.
The module's PostgreSQL tests exercise the current schema and actual restricted
runtime grants with independently authenticated connections. Its scoped
runtime policy denies deletion of the immutable source Inbox and partition
progress; Local deployed grants remain subject to the #285 startup gate.

The Boot runtime exposes Spring Boot Actuator on `management.server.port: 8080`
(`health,info,prometheus` including `/actuator/prometheus`) and toggles OpenTelemetry
tracing/export via `SIMPLEMATCH_OTEL_ENABLED` (default `false`). A failed exporter
does not change source verification, publication, or ACK. These signals are not
readiness or admission authority.

The module also owns `JdbcMarketDataSourceLedger`, the minimal durable source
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
selected physical `matching.commands` and `matching.events` topology (5 or 15),
the actual first retained Open Barrier on each command partition, canonical
command keys, session, artifact, routing and Matching image digest. Later
commands may already exist. For now every event partition must have an empty
retained log with beginning/end offset zero: any source event, truncated
barrier or inconsistent identity fails closed rather than inventing a seek.
`pinVerifiedGeneration(Connection, VerifiedSourceBoundary)` runs only after
Kafka verification completes and atomically persists the complete source
identity (including `partition_count`, `matching_image_digest`, both broker-owned
Kafka topic instance IDs and a SHA-256 of every raw Open Barrier key and payload in
physical partition order) and one zero checkpoint per selected partition in a
caller-owned PostgreSQL transaction. Neither verifier nor pin commits a Kafka
offset; Kafka scanning never holds a PostgreSQL lock. Fresh pin transactions
bound PostgreSQL lock, statement and transaction waits to 2s, 5s and 10s,
respectively; a contended generation INSERT rolls back without a partial pin.
The source ledger's real
PostgreSQL tests cover replay, generation, corruption, rollback and a separately
authenticated non-owner Runtime principal.

The source-only `KafkaRetainedHistoryVerifier.verify` cold/rebalance preflight
requires an existing durable generation with both original Kafka topic IDs,
the ordered Open Barrier fingerprint, and all selected independently audited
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

Under the approved Local singleton model (#351/#404), one authorized runtime
uses the fixed Kafka consumer group and a healthy Kubernetes one-replica
`Recreate` Deployment or an operator-controlled graceful stop/delete before
replacement. The reader and authenticated streams must terminate before a
replacement starts. Independently running groups/processes, forced deletion
and node partitions are outside this model. The runtime uses its restricted
pool principal and retains transaction-level row serialization, source
identity and checkpoint/sequence checks. No dedicated PostgreSQL advisory
session, idle liveness probe, Lease or replacement ownership lock is used.
Actual source or PostgreSQL delivery failures terminate the runtime and its
live streams. An idle committed snapshot does not prove current market state.

The current acceptance is ordinary restart with the existing durable
generation, complete retained-source proof, exact PostgreSQL commit before
Kafka ACK and reconnect/bootstrap. Same-session offline rebuild and its
maintenance command are retired.
An irrecoverable projection stays unavailable; a fresh isolated generation
requires separate authorization.

Spring Boot configures one Hikari DataSource from native JDBC URL, username
and password settings, using default pool sizing and a two-second checkout
timeout. Spring's transaction manager commits or rolls back source writes,
fresh pinning and consistent cold reads. The pool checkout timeout is not a
driver connect/socket or SQL transaction timeout. PostgreSQL's original error
remains available when a transaction timeout terminates the session and
rollback also fails.

`MarketDataSourceStartup.pinIfAbsent` establishes the first legal source:
on a fresh database it proves all selected retained Open Barriers and empty event
partitions before atomically pinning generation and zero progress. With an existing pin it
does not scan retained history. At complete partition assignment, the reader
verifies the complete retained Kafka history against PostgreSQL and requires
the configured generation and Matching image to match the durable source
before seeking. No cached proof is accepted. A missing generation with
nonempty Kafka events cannot adopt a new baseline; proof never commits a
Kafka offset.

The MDS-02/03 Book slice is `MarketDataBookApplication`. Its public
`validate(ConsumerRecord<byte[], byte[]>, pinnedGeneration)` requires the
retained `matching.events` Kafka record's immutable `CreateTime`, parses and
validates final Matching Event wire identity, selected-partition Kafka transport,
and pinned session/artifact/route **before** PostgreSQL work. Replay must re-read the same retained records and timestamps, not sample replay wall time.
Its `apply(callerTransaction, validatedBookSource)` appends exact physical
source bytes; on `APPENDED` applies `ORDER_RESTED`, `TRADE_EXECUTED`,
`ORDER_CANCELLED` or `ORDER_EXPIRED` to the
Book. Each price level contains remaining shares and the count of resident
orders; full-depth per-side remaining shares and order counts include levels
outside the displayed five. PostgreSQL groups resident orders by price and
computes exact totals before limiting the public levels.
Maker trades require matching account, generation, instrument, side, maker
price and exact pre-fill leaves; takers never enter the Book through a trade.
Each trade updates last price/quantity and produces a complete five-level
protobuf Snapshot even if visible Book levels do not otherwise change.
The instrument sequence increases once per visible change; the original Kafka
record timestamp supplies the snapshot's generated time. Aggregate price-level
quantities and full-depth totals outside signed 64-bit range fail closed instead
of narrowing silently. Durable snapshots must contain all four full-depth totals,
including explicit zeros for empty sides; missing totals are not treated as zero.
User-requested cancellation and session expiry delete only a matching durable
Book order (account, generation, instrument, side, exact pre-terminal leaves).
An IOC remainder or unfilled FOK was never resting: its validated source
advances Inbox/progress without deleting the Book or publishing a synthetic
Snapshot; a conflicting resident order fails closed. Resting additions and
removals below the public fifth level change totals and advance Instrument
Sequence even when the displayed price levels are unchanged.
The caller owns the single transaction and must commit before exposing the
returned view. Physical/business replays do not modify the Book or latest.
The `MarketDataSourceDelivery` module owns the PostgreSQL transaction and invokes
Kafka ACK only after a successful commit. SQL or Book failures roll back all
effects and never ACK; PG commit followed by ACK failure retains durable progress,
so replay is idempotent. Each PostgreSQL 18 transaction uses `SET LOCAL`
`lock_timeout=2s`, `statement_timeout=5s` and `transaction_timeout=10s`.
A contended global progress row fails closed without ACK (SQLSTATE `55P03`);
the timeouts do not alter the pooled connection's session defaults.
`MarketDataKafkaSourceReader` provides a single-threaded
Kafka consumer-group polling interface with automatic Kafka commits disabled.
Every partition assignment first verifies retained source history, reads durable
PostgreSQL progress and explicitly seeks those physical offsets. The reader
commits the Kafka offset of each delivered record only after PostgreSQL commit;
any source proof, delivery or commit failure requires closing and restarting the
reader. Isolated Kafka 4.4.0 and PostgreSQL 18.4 tests cover a process-loss
window between those commits and a subsequent event without duplication.

The new source-backed gRPC interface retains
`MarketDataService.SubscribeMarketDataSnapshots` and its complete
`MarketDataSnapshot` wire. `MarketDataCommittedSnapshots` reads a single
PostgreSQL-committed view, rejecting stale generations or mismatched persisted
EventID, Kafka partition, offset, observation time, instrument or sequence.
`MarketDataCommittedSnapshots` bounds each JDBC bootstrap query to 2 seconds;
a blocked database read fails closed rather than retaining a subscriber indefinitely.
`MarketDataSnapshotSubscriptions` registers subscribers before loading that view,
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

`MarketDataGrpcServer.start` adds a callable mutual-TLS-only listener
lifecycle. It requires a server certificate, private key, and trusted client
CA; authenticated client certificates are mandatory. Its shutdown terminates
subscriptions. A disposable loopback test verifies the existing RPC over
authenticated TLS and rejects anonymous, untrusted-certificate and plaintext
clients. There is no
plaintext runtime fallback.

`MarketDataRuntime.start` now owns a continuously polling single-threaded
Kafka reader and mTLS listener. It only exposes the public socket after
verifying all selected assigned partitions and the durable Kafka/PG history.
Source preparation buffers the first bounded Kafka poll batch without writing
PostgreSQL or acknowledging Kafka. The listener must bind with mutual TLS before
that batch can be applied. A missing certificate or unavailable gRPC port cannot
consume or acknowledge existing source backlog.
Partition revocation or partial ownership fails closed, closes active streams
with an error and terminates the runtime; a second consumer cannot silently
divide the exclusive source writer. Its caller owns the restricted PostgreSQL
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

### Runtime simplification

[#351](https://github.com/WenHsuanYu/SimpleMatch/issues/351) consolidates the
full source scan at assignment, retaining the initial empty-source proof
and fresh assignment proof. Native Kafka group callbacks and explicit
Netty gRPC startup preserve the requirement that no listener or backlog
delivery precede proof. Native gRPC readiness callbacks and Context
cancellation operate with bounded application subscriber queues and durable
bootstrap ordering; an automatic listener lifecycle would require additional
source-readiness coordination. The normal graceful stop/restart contract
does not certify forced deletion or a worst-case Pod shutdown guarantee.
Completed historical query availability is owned by #408.

### Current implementation

`MarketDataApplication` is the Spring Boot entry point.
It requires matching environment and Spring profile, and
`SIMPLEMATCH_MATCHING_TOPOLOGY_PROFILE` (Local defaults to five partitions;
Staging and Production require fifteen). Local is the only deployed
acceptance environment. It also requires native
`SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME` and
`SPRING_DATASOURCE_PASSWORD` for the dedicated
`market_data_runtime` principal, and an explicit generation/session
identity from `SIMPLEMATCH_MDS_GENERATION_ID`,
`SIMPLEMATCH_TRADING_SESSION_ID`, `SIMPLEMATCH_TRADING_DAY`,
`SIMPLEMATCH_MARKET_REFERENCE_SHA256`,
`SIMPLEMATCH_ROUTING_ALGORITHM_VERSION` and
`SIMPLEMATCH_MATCHING_IMAGE_DIGEST`. The generation ID must remain stable
across ordinary restarts, as must the pinned partition count.
Flyway V2 retains existing five-partition source pins and allows partition
IDs through 14; the runtime rejects positions outside its pinned topology.
Kafka configuration is supplied by
`SIMPLEMATCH_MDS_KAFKA_BOOTSTRAP` and
`SIMPLEMATCH_MDS_KAFKA_GROUP_ID`; the public port comes from
`SIMPLEMATCH_MDS_GRPC_PORT`. The process requires
`SIMPLEMATCH_GRPC_SECURITY_TLS_ENABLED=true` with the existing
`SIMPLEMATCH_GRPC_SECURITY_CERTIFICATE_PATH`,
`SIMPLEMATCH_GRPC_SECURITY_PRIVATE_KEY_PATH` and
`SIMPLEMATCH_GRPC_SECURITY_TRUST_CERTIFICATE_PATH` values.
The process never migrates a database; it verifies both session and current
PostgreSQL principals and exits on a fatal source error. Boot manages the
runtime, pool and telemetry lifecycle; shutdown closes the runtime before
the pool and telemetry.

The Deployment, Service, ServiceAccount and restricted Flyway Job live in
`deploy/k8s/base/apps/market-data-service.yaml` (patched by `deploy/k8s/overlays/local/`).
The native Gradle `:services:market-data-service:bootBuildImage` task builds the
Java 25 Paketo CNB image. The Pod never mounts a Kubernetes API token and uses
HTTP GET `readinessProbe` and `startupProbe` on `/actuator/health/readiness` and
`livenessProbe` on `/actuator/health/liveness` (port `8080`, `management`).

The operator must independently provision `market-data-service-secrets`
(`postgres_jdbc_url`, `postgres_user`, `postgres_password` authenticated
as **market_data_runtime**),
`market-data-service-owner-migration-secrets` (`FLYWAY_URL`, `FLYWAY_PASSWORD`,
with the Flyway Job's fixed `FLYWAY_USER=market_data_migrator`),
and `market-data-service-grpc-tls`
(`tls.crt`, `tls.key`, `ca.crt`). Never reuse Projection or database
owner credentials. The immutable `market-data-service-source-config` ConfigMap supplies:
`generation_id`, `market_reference_sha256`, and
`routing_algorithm_version`. The existing `matching-session-config`
must also contain verified trading-session ID, trading day and Matching image
digest. Missing keys, Secrets or certificates block Pod startup; the
application then independently checks the PostgreSQL session principal and
retained-source generation. Do not invent generation, source hash or image
identity from runtime wall time.

Verify actual restricted runtime/migrator grants, immutable source identity, client/server mTLS and complete selected source continuity through applicable deployment and recovery acceptance. A cold retained-source proof is finite, not a continuously held Kafka lease.
