# Runtime market-data projection certification

This retained verification contract describes the legacy Market Data runtime for issue #133.
ADR-0018 selects Unified Market Data as the successor. Historical results here do not
certify the accepted target or authorize deployment. The original #133 gate verifies
the existing `market-data-projection` and `marketdata-streamer` modules through their deployed public
interfaces. It does not create another production module and does not treat the offline Market
Reference builder as runtime market data.

## Capability and ownership

The runtime market-data projection is a non-critical, rebuildable read model. It consumes retained
`matching.events`, stores projection-owned PostgreSQL state, repairs a disposable Redis snapshot,
publishes versioned complete snapshots to `marketdata.events`, and exposes those snapshots through
the `marketdata-streamer` gRPC subscription interface.

Matching remains the authority for order books and trades. Persistence remains the authority for
permanent trade facts, while Account Authority and QuickFIX retain their own critical effects. A
projection, Redis, publisher, streamer, or subscriber failure must not pause admission, stop
Matching, or change any critical consumer's durable position.

The existing interfaces are the certification seams:

- `matching.events` is the retained input interface.
- The projection-owned PostgreSQL schema and authenticated replay reset are the durable rebuild
  interface.
- Redis is a disposable cache adapter repaired from PostgreSQL.
- `marketdata.events` is the versioned snapshot publication interface.
- `MarketDataService.SubscribeMarketDataSnapshots` is the public subscriber interface.

The application interfaces and their focused tests remain the fast behavioral gate. Deployment
certification must not call implementation classes, private methods, or repository adapters
directly.

The Local CDC replacement under ADR-0013 adds a PostgreSQL-to-Debezium-to-Kafka seam.
Verify capture before the first projection intent, normal per-instrument sequence order,
complete logical intent coverage and the original key, identity and payload bytes. The
Market Data Connect worker group and internal topics must be independent of Risk and Account.
Do not use connector REST readiness or outbox row counts alone as a publication oracle.
The same-history rebuild retains intents; the public observer must use durable streamer
bootstrap rather than expect already published intents to be recreated. The #247 normal
publication slice alone does not establish recovery or complete Local certification.

The #250 focused RF3 fixture establishes a committed streaming checkpoint, kills the
actual task owner, verifies takeover by the surviving worker and resumes the retained
slot/WAL. It also verifies output-partition leader election and total Kafka interruption,
including producer/consumer failures, real projection commits and eventual exact logical
publication after recovery. A leader election with two in-sync replicas does not by itself
establish uninterrupted CDC delivery: the fixture observed delayed publication until the
stopped broker rejoined. Outage-time projection inputs were received before interruption;
this is not evidence of new Kafka input consumption during total outage. The fixture's
one-second offset flush and zero scheduled rebalance delay are not deployed RTO settings.
The #251 focused RF3 fixture separately proves actual slot loss, retained-intent coverage
under an outbox write fence, a fresh consistent snapshot and subsequent streaming checkpoint.
It observes exact recovery duplicates and independently rescans all output partitions. The
controlled procedure retains the original offsets and business history, with no projection
reset. The test does not certify deployed operator execution or physical WAL invalidation.
Resource protection (#252), replay convergence (#253) and complete Local certification (#254)
remain separate.

The #248 focused Streamer acceptance seam uses the existing Kafka listener and a separate
PostgreSQL owner schema. Within one history, sequence is the monotonic version; the stored
wire payload is the latest accepted complete snapshot, not a full event history. Compact
identity fingerprints retain the accepted and otherwise valid stale identities, so even
superseded identities cannot be reused with changed business contents or sequence.
Equal-version or identity conflicts are isolated and observable; stale versions cannot replace
the stored snapshot. The fingerprint table grows with distinct identities, with no automatic
cleanup. Commit acceptance before fan-out and acknowledgment;
verify unchanged broker offsets on storage failure, retry after the commit-before-fan-out
window, and no duplicate visible update. A committed snapshot may not have reached a subscriber
when a process fails, and database/Kafka/network delivery are not one atomic transaction.

The #249 subscription seam registers before the committed latest-table read, delivers the
initial set outside the bounded live queue, and uses a venue/symbol sequence watermark to
discard overlapping stale/equivalent live records. Test a gated bootstrap with concurrent live
publication, a bootstrap set larger than the live queue, both filter forms, gRPC readiness,
and a blocked terminal callback isolated from another subscriber. With the real PostgreSQL and
Kafka fixture, reconnect through a fresh Spring service and loopback gRPC transport before the
unacknowledged durable record is retried and again after stale/duplicate and storage recovery;
assert the exact latest snapshot and unchanged broker offset. A full queue terminates a slow
subscriber; reconnect reads durable state, not every intervening event. These focused tests do
not prove a deployed process kill/restart, #253 replay convergence or #254 complete Local
certification.

## Required scenarios

### Live projection and streaming

Submit a run-owned order through the retained trading ingress and identify its exact final Matching
Event. Observe a complete market-data snapshot for the same venue and symbol through the public
gRPC subscription. The evidence must correlate the source event identity, instrument sequence,
source partition and offset, and snapshot freshness. The subscriber must receive a snapshot before
any later update for that instrument.

### Redis outage and repair

Make only the run-owned Redis dependency unavailable while Matching and the critical consumers stay
healthy. A new Matching Event must remain durable in the projection-owned PostgreSQL state even
when Redis cannot be updated. After Redis recovers, the cache repair path must recreate the latest
snapshot without replaying or mutating critical business state.

### Replay and deterministic rebuild

Record a baseline snapshot and all critical consumer positions. Use the authenticated projection
reset interface, reset only the `market-data-projection` Kafka group to the retained replay start,
and restart the projection. The rebuilt snapshot must equal the baseline business view and restart
its projection-owned sequence deterministically. Critical consumer positions and permanent
business state must remain unchanged.

### Gap and slow-subscriber policy

Focused tests at the application and gRPC subscription interfaces must prove that a source-position
gap marks the projection for resynchronization and that a subscriber exceeding its bounded queue is
terminated without blocking publication to other subscribers. The deployment run records these
focused test results; it does not manufacture an invalid record in a shared authoritative topic.

## Evidence and verdict

The existing recovery evidence executable evaluates the five retained JSON files through its `market-data` command.
See the [evaluator contract](../../../tools/recovery-evidence-verifier/README.md#market-data-verdict) for check names and failure behavior.
Its Jupiter tests replace the former Shell verdict contract.
The deployed `KubernetesMarketDataRebuild` scenario uses the same verifier.
`VerificationRun` owns the environment and requires successful restoration and cleanup.

The selected Jupiter scenario writes machine-readable evidence under a run-owned directory.
It writes its R16 verdict only after checking restoration. The complete local result additionally
requires the other retained S5 requirements and cleanup. Relevant evidence includes:

- repository source revision, namespace, trading day, and image identities;
- correlated Matching Event and market-data snapshot identities and positions;
- PostgreSQL and Redis state before outage, during outage, after repair, and after replay;
- projection, streamer, Matching, admission, and all critical-consumer health observations;
- critical consumer positions before and after projection-only failure and replay;
- focused gap and slow-subscriber test results; and
- cleanup and restoration status.

Failure evidence must identify the last completed phase and preserve enough diagnostic context to
distinguish source, projection, cache, publication, and subscriber failures. A retry or dead-letter
record is diagnostic evidence for this rebuildable projection; it is not permission to skip a
critical consumer record.

## Completion gate

Issue #133 can close only when focused module tests, the market-data deployment certification,
static analysis, Flyway checks, documentation checks, and the GitHub Actions runs for the final
commit pass. Repository readiness without an executed deployment run is partial evidence, not
certification. The local production-like result proves the retained repository deployment shape; it
does not claim external production promotion, cross-region availability, or exactly-once network
delivery.

## Latest retained result

The dated result below is historical. The 2026-10-20 development baseline and
its separately recorded market-data verdict are in
[Current development verification](current-local-certification.md).
The [final S5 P6 result](../../plans/archive/shell-test-reduction-s5.md#2026-11-09-final-s5-p6-evidence-and-handoff)
records the latest complete-local verification.

The local production-like run on 2026-08-27 passed for source revision
`10ba747c1ce8abd474468cd1b77042ebd1eaf505` and immutable projection image digest
`sha256:f537b22e2ea35302230ecd4e5a84279cd0ff297e7df409880e409a029d7e624c`. The
retained verdict passed deterministic replay, Redis repair, projection and streamer restoration,
15-partition Matching isolation, and critical-consumer state isolation. The runner also restored
the projection to two replicas, Redis to one replica, and removed the temporary authenticated
replay configuration.
