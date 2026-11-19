# Matching fail-closed and shutdown verification (2026-11-20)

## Scope and authority

This is a local, source-aligned engineering record for the Native Matching
runtime. The tested code was based on `25da6ae2` plus the four scoped C++
working-tree changes below. An independent documentation-only commit
`cb95647b` advanced `master` during verification; it did not alter these
Native source or test inputs. This record is **not** a completed production,
broker-connected, Kubernetes, or `verifyAll` certification.

The authoritative contracts remain [ADR 0009](../adr/0009-kafka-journaled-lmax-matching.md)
and [ADR 0011](../adr/0011-native-disruptor-sequencing.md): Kafka is the
ordered, durable command journal; two bounded Disruptor SPSC data rings
carry inputs and framed outputs; only persisted delivery ACKs allow the
highest contiguous input offset to commit. Publication remains at least
once, with deterministic identities and downstream inbox deduplication.

## Gate A: correctness and failure recovery

Affected production files:

- `matching-engine/src/partition_replay_coordinator.cpp`
- `matching-engine/src/matching_partition_runtime_driver.cpp`

Permanent public-interface regression tests were added only in:

- `matching-engine/tests/partition_replay_coordinator_test.cpp`
- `matching-engine/tests/matching_partition_runtime_driver_test.cpp`

### Contract and test-first evidence

1. **Fatal publication is terminal.** After a delivery report of `kFatal`,
   the Coordinator cannot offer another publication, mark another submission,
   accept a late persisted ACK, expose the next commit offset, or confirm an
   offset commit. The prior implementation failed four assertions in the new
   `FatalDeliveryStopsFurtherPublicationAndCommit` test. The implementation
   now checks the terminal state at each relevant public operation.
2. **Fatal propagates to the Driver in the same step.** The test
   `FatalAsyncDeliveryStopsLaterIngestSubmissionAndCommit` proves that a
   fatal async completion makes the current `run_once()` return
   `kFailedClosed`, without polling another command, submitting another
   event, or advancing a Kafka offset. Ordinary transient publisher failure
   still has a distinct `kPublicationUnavailable` outcome.
3. **Shutdown accounts for accepted input before output registration.** The
   previous drain loop considered only pending publications; an accepted
   command can still be processing, or its EOI can be awaiting the output
   consumer, while the publication count is zero. The shutdown contract now
   requires both pending-input and pending-publication counts to be zero,
   confirmed ownership, no terminal failure, and a stopped writer. Tests
   cover zero-output EOI, a one-output command, and existing failed-closed
   state. They do not manufacture a Kafka input commit from an in-memory EOI.
4. **Temporary publisher rejection can recover before the deadline.** The
   initial `ShutdownRetriesTransientPublicationFailureBeforeDeadline` test
   failed three assertions: shutdown returned false, there was one publish
   attempt instead of two, and no successful publication. The shutdown loop
   now retries nonfatal publisher backpressure while time remains and requests
   a sleep of no more than one millisecond between iterations, outside the
   Matching hot path. Actual wake-up timing is scheduler-dependent. Terminal
   Coordinator, ownership and Supervisor failures still stop the drain.
5. **Post-Core publisher exception does not silently commit input.** A fake
   publisher throws *after* the Core has mutated an order book and the
   Coordinator has framed its output. Test
   `PublisherExceptionRetainsUncommittedEventForDeterministicKafkaReplay`
   verifies the commit remains at the prior Open Barrier, pending output is
   retained, and an independently constructed fresh Core and Coordinator
   reproduce the exact event key, bytes, source offset, and Core checksum.
   This is **not** an injected exception halfway through Core mutation or a
   full broker-backed process-restart test.

### Source-aligned local verification

| Preset | Build | CTest | Scope |
| --- | --- | --- | --- |
| `dev-debug` | PASS | **119/119 PASS** | Native unit and bounded benchmark |
| `ci-fast` | PASS | **119/119 PASS** | Native fast validation |
| `ci-sanitize` | PASS | **119/119 PASS** | Native ASan/UBSan |
| `full-native-dev` | PASS | **136/136 PASS** | Native plus messaging-adapter tests |

The two source-confirmed RED phases were executed before their respective
production fixes. After the fixes, the Coordinator/Driver filtered suite
passed **34/34**. `git diff --check` on the four scoped files passed.
The existing
`DisruptorSequencingTest.TwoRingChannelsPreserveZeroOneManyFramesConcurrently`
also passed **50/50** repeated local GTest invocations. This is a bounded
concurrency regression, **not** a ThreadSanitizer result.

An isolated GCC 15.2.0 CMake build at ignored `out/build/gate-a-tsan`
instrumented the project-owned native source with `-fsanitize=thread
-fno-omit-frame-pointer -O1` and linked with `-fsanitize=thread`.
`TSAN_OPTIONS=halt_on_error=1` then completed **67/67 PASS** across
`DisruptorSequencingTest`, `MatchingRuntimeTest`,
`MatchingRuntimeSupervisorTest`, `MatchingPartitionRuntimeDriverTest`, and
`PartitionReplayCoordinatorTest`; no ThreadSanitizer data-race report was
observed. This is targeted, source-aligned two-channel and adapter coverage,
**not** a complete ThreadSanitizer test of the entire Matching stack or
its external brokers. Third-party dependency libraries were not rebuilt
with TSan instrumentation.
The existing Google-style formatter and nearby source conventions differ
on GTest include order and pointer/reference whitespace; no repository-wide
formatting operation or clang-tidy policy change was made. The scoped
`git clang-format --diff HEAD` subsequently reported no changed-line
formatting delta.

LLVM 21.1.8 `clang-tidy` completed a report-only inspection of the four
changed Native translation units using the existing
`out/build/full-clang-tidy-report` compilation database (exit 0). It
emitted advisory warnings, including existing test fixture/style sites;
this is **not** a claim that the warnings were resolved or a passing
warning-free static-analysis baseline.

## Gate B: bounded benchmark evidence, not parity

Executed the existing `simplematch-matching-capacity-benchmark` from the
`full-native-dev` build three times with `--warmup 20 --iterations 200
--maximum-resting-orders 32`. Each run used 150 synthetic books and measured
60,000 Core commands. The program reported CPU affinity `0-15`, and its
deterministic serialized-event and state checksums matched independent replay
each time; all runs had zero rejected commands, lost events, or duplicate IDs.

| Run | Core p50 (ns) | Core p99 (ns) | Commands/s | Peak RSS (bytes) |
| --- | ---: | ---: | ---: | ---: |
| 1 | 2,976 | 7,534 | 62,244.198 | 99,704,832 |
| 2 | 3,106 | 8,146 | 59,245.365 | 99,749,888 |
| 3 | 3,066 | 7,915 | 60,221.859 | 99,512,320 |

**Interpretation:** The p50/p99 latency fields time
`DeterministicMatchingCore::process()` only. The commands/s denominator spans
the synthetic measured loop, including event validation, encoding and
integrity accounting; peak RSS covers the whole benchmark process. None of
these measurements includes Disruptor Ring transport or the full
Coordinator/Publisher/Kafka path, and no before/after comparison against the
former SPSC implementation was performed. Do not use these values to claim
improved Disruptor throughput, CPU usage, or production p99. No
performance-driven Disruptor API extension is justified by this evidence.

## Unverified obligations and decision

- The shutdown deadline is cooperative: a blocking publisher call or the
  Supervisor's fallback thread join can exceed it. A failed shutdown cannot
  cancel Kafka publications already submitted; journal replay and downstream
  deduplication remain necessary.
- Full-process ThreadSanitizer coverage beyond the 67 targeted native tests,
  broker-connected lost-callback/overflow and fatal delivery injection,
  multi-output async shutdown, and
  Core mid-mutation exception injection are **not verified** here.
- Actual production-like memory and latency envelopes, pinned-image replay
  in Kubernetes, complete local `./gradlew verifyAll`, and Hosted CI are
  **not run** by this focused change. Follow their runbooks and ownership
  gates before claiming any complete-local or production PASS.
- No new Java Disruptor Batch Rewind, Batch Claim/Publish, EventTranslator,
  DSL graph, EventPoller/dynamic gating, or wait-strategy API was introduced.
  Any optional extension requires a distinct measured production bottleneck,
  an accepted interface contract, and source-aligned correctness tests.

Related completed issue contracts were read: [#127, LMAX-style Matching
runtime](https://github.com/WenHsuanYu/SimpleMatch/issues/127) and [#128,
Kafka replay and barriers](https://github.com/WenHsuanYu/SimpleMatch/issues/128).
This local verification record does not change either Issue's status or
authorize a push, Hosted CI execution, or cluster modification. New
broker-connected and performance-parity acceptance work needs its own
explicitly scoped issue and source-aligned evidence.
