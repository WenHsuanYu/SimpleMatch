# P4 logical sequence: consumer safety prerequisite (2026-11-24)

## Status

**NOT ACTIVATED.** The strict physical-offset adjacency checks in Query
(`JdbcQueryProjectionState.java:113,190-197`) and Market Data
(`MarketDataProjectionProgressStore.java:18-45`) remain enabled. P0 strict
Kafka ownership and atomic publication remain BLOCKED. See
[Matching Local safety and verification](../../plans/matching-local-safety-and-verification.md)
for the maintained requirements; the completion-header proposal is historical.

## Verified narrow correction

`QueryProjectionKafkaConsumer.onMatchingEvent` formerly acknowledged an
unverified `matching.events` Kafka offset after persisting a
`GAP_DETECTED` recovery marker. Its Matching-only gap branch now persists
the recovery marker and propagates a listener exception without invoking
`Acknowledgment.acknowledge()`. The `account.lifecycle` listener is
unchanged. No checkpoint schema, business-effect transaction or downstream
logical acceptance rule is modified.

Public listener-seam test:
`QueryProjectionKafkaConsumerTest.matchingGapMarksRecoveryRequiredWithoutAcknowledgingUnverifiedOffset`
asserts that the exact physical source position is marked for recovery,
the exception is propagated with the original gap as cause, and the
listener does not acknowledge the record. RED before source change:
1 failed; GREEN after: QueryProjectionKafkaConsumerTest suite PASS.
`checkstyleMain` and `pmdMain` PASS (`checkstyleTest` and `pmdTest`
are disabled by the existing build configuration).

## Matching-only container failure handling

The Matching listener now names `queryMatchingKafkaListenerContainerFactory`
explicitly. The dedicated factory reuses Spring Boot's listener configurer,
including the configured `manual_immediate` acknowledgment mode, and
overrides only its error handler with Spring Kafka 4.1
`CommonContainerStoppingErrorHandler`. On a listener exception this handler
stops the Matching container abnormally rather than treating the failed
record as recovered after finite retries. The Account lifecycle listener
continues to reference the default factory, unchanged.

`QueryProjectionKafkaConsumerTest` asserted the listener routing with a
RED failure before the new wiring and GREEN afterward. The isolated
`QueryMatchingKafkaListenerFactoryTest` verifies the actual Spring Boot
factory configuration and Account factory independence.

The permanent `QueryMatchingKafkaListenerBrokerTest` uses a disposable
in-process Embedded Kafka 4.2.1 broker, **without Docker**, and tests the
actual Spring Kafka container. Three distinct Matching records are written
to one topic/partition. The first record at offset zero is successfully
acknowledged; a forced projection gap at offset one then verifies:

- the first completed record is committed at next offset one;
- the second record marks the exact physical recovery location and stops the
  Matching container; the later third record remains unprocessed;
- a real broker group committed-offset query remains **one**, not two;
- restarting the same container/group reprocesses failed offset one, stops
  again, and still leaves committed next offset at one.

The test waits for actual Spring Kafka `ConsumerStoppedEvent` lifecycle
notification before inspecting committed offset or restarting, rather than
relying only on the asynchronous container `isRunning()` state.

The first isolated broker run caught a test-only deserializer mismatch
(the test context did not inherit application.yaml); explicitly pinning
the production-equivalent ByteArray value deserializer corrected this.
These broker checks establish fail-closed progress for the exercised error
path, not arbitrary interleavings, multiple partitions or deployed config
overrides. They do **not** establish strict P0 Kafka Lease fencing, Kafka
transactional output atomicity, or P4 logical-completion correctness.
The stopping handler also stops for transient Matching listener failures;
this deliberately trades automatic recovery for safety. Alerting/readiness
for a stopped Matching listener and an operator recovery/rebuild procedure
still require an explicit operational check. A healthy application process
does not by itself prove its Matching listener is processing events.

## Remaining P4 activation gates

The current Matching record identifies a candidate logical slot by
`(trading_session_id, partition_id, source_input_offset, output_index)`.
The source command's completed output count and terminal digest are **not**
published as a validated, authoritative closure. A later physical event
alone cannot prove that an intervening Kafka offset contains no committed
business event. Removing the `offset + 1` rule before closure validation
would admit missing records.

Required before activation: versioned terminal completion metadata and
explicit zero-output receipts; ordered publisher/ambiguous-retry proof;
durable logical-slot and physical-resume checkpoints with an atomic
Inbox/effect transition; staged/read-verified bounded multi-event commands;
Kafka lineage, retention and restart validation; safe Matching-only and
Market Data error handling; reader-first rollout for all five consumers;
and independent strict Lease P0 verification. Avoid new Kafka topics,
global sequencers and changes to the two SPSC rings.
