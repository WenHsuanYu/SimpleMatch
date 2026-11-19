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

## Follow-up: terminal-state and concurrent-effect hardening

### Scope and acceptance contract

This follow-up was implemented against `491c9c019e46a99fdd1734ad527a6b42e0fe117c`
on local `master`, with eight scoped Native production/header/test changes.
The original Gate A/B results above (119/119 and 136/136 Native, and
67/67 TSan) remain historical evidence for the earlier implementation.
The results below apply to the follow-up working tree, **not** retroactively
to that earlier source revision.

Three additional correctness obligations motivated this work:

1. A Coordinator already in `kFailedClosed` must not consume a pending
   Open/Close Barrier end-of-input marker, revive `kOpen`/`kClosed`, or
   reopen Kafka commit eligibility. Four terminal guards now cover
   `continue_processing`, `drain_threaded_outputs`, active command
   processing, and active command output draining.
2. A Coordinator failure first observed during threaded drain must surface
   as `MatchingPartitionDriverStep::kFailedClosed` in that same Driver
   `run_once()`, not `kBackpressured`.
3. Supervisor failure must close admission to **new local external Kafka
   operations**, including synchronous publish, asynchronous submit, and
   synchronous input offset commit. An atomic-only state recheck does not
   close the gap between checking and entering a potentially blocking
   publisher/commit call.

### Test-first evidence and regression scenarios

Thirteen permanent regression tests were added through public
Coordinator/Driver/Supervisor seams:

| Target | New tests | Verified behavior |
| --- | ---: | --- |
| Coordinator | 3 | Pending Open and late Open/Close EOI cannot revive a failed session or expose a commit offset. |
| Driver drain | 1 | Coordinator terminal failure returns `kFailedClosed` in the same step. |
| Supervisor effect/lifecycle | 5 | In-flight effect delays final failure; background observer failure closes admission; observed ownership revocation closes admission; shutdown does not report stopped with a live effect or before its active observer completes. |
| Driver shutdown | 4 | Delayed async persisted ACK, missing ACK, permanent publisher rejection, and self-fence while draining. |

The three Coordinator tests were RED against the original source (3/3
failed), including a previously reopened commit offset. The Driver drain
regression was RED as `kBackpressured` instead of `kFailedClosed`.
The first Supervisor effect test was compile-RED because the RAII admission
API and `kFailing` did not exist. Subsequent independent review exposed
three further GREEN-after-RED defects: ownership already revoked without a
Supervisor observer notification still admitted a new effect; shutdown
reported `kStopped` with a live external effect permit; and the last permit
could promote `kQuiescing` to `kStopped` while an ownership observer was
still executing, masking a later observer failure. The latter test first
failed with `kStopped` and an empty failure reason, then passed after the
release path also required `ownership_stopped_`; its blocked-observer
interleaving was subsequently strengthened with a C++20 thread-local
writer-exit notifier, whose destructor runs after `mark_writer_stopped()`.
This provides a semaphore-synchronized public test seam without a
sleep-based writer-stop guess. The strengthened test was RED against a
temporary source-aligned reversion of the release predicate (misreported
`kStopped` and swallowed observer failure), then the minimal fix was
restored. The earlier timing-window variant passed 20 GREEN repetitions.
The four shutdown scenarios principally
close **test coverage gaps**; they do not establish four independent
pre-existing production defects.

The delayed-ACK shutdown test injects a real `kPersisted` completion on the
third publisher service callback and requires pending work to drain before
success; it does **not** claim an in-memory eligible offset was committed to
Kafka. The missing-ACK test requires shutdown failure with pending state
retained. The permanently unavailable publisher test drives a real order
through the Driver to register a pending publication, then rejects through
the bounded shutdown interval. The ownership-revocation test uses the
public Lease permit's renewal-uncertainty/evaluation methods and requires
failure without any additional publication or offset commit.

### External-effect admission, ordering, and limits

`MatchingRuntimeSupervisor::try_begin_external_effect()` checks observable
ownership validity outside the control mutex; admission and its in-flight
counter increment are then serialized under a **short control-mutex
critical section**. A move-only, `noexcept` RAII
`ExternalEffectPermit` releases that counter on all Driver exit paths.
`fail_closed()` closes future admissions, preserves the first reason,
requests writer stop, and transitions to `kFailing` while any previously
admitted external effect is still outstanding. The last release transitions
`kFailing` to final `kFailedClosed`. Driver treats both as failed states.
`shutdown()` also cannot mark `kStopped` while an effect is outstanding,
or promote it from the release path before the ownership observer has stopped.
The new `kFailing` enum value is appended **after** existing enum values
so previously assigned underlying integers remain unchanged.

No Supervisor control mutex is held across publisher, commit, ownership
adapter callbacks, or thread joins. This avoids blocking failure admission
behind Kafka I/O and avoids callback-reentrant deadlock. The guarantee is
local: no **new** guarded publish/submit/commit call starts after the
Supervisor reaches final `kFailedClosed`; an earlier admitted call may
continue while state is `kFailing`, and its broker ACK may arrive later.
This does not retract an already submitted remote Kafka effect.

The ownership permit and Supervisor mutex are separate synchronization
domains. If Lease revocation becomes observable **before** the ownership
check, admission fails and the Supervisor records
`MATCHING_OWNERSHIP_LOST`. Revocation **after** that check, but before the
mutex-protected admission, is not proven globally atomic with admission;
no claim of strict linearizability across remote Kubernetes Lease changes
is made. `ExternalEffectPermit` borrows the Supervisor and **must be
destroyed before its Supervisor**; the Driver enforces this with lexical
scopes, but misuse of the public permit outside that lifetime remains an
API precondition, not a shared-ownership guarantee.

The async publisher's `service()` polls previously submitted rdKafka
delivery callbacks, so a late completion is distinct from initiating a new
publish. The Driver checks terminal state on either side of service and
before actual submit/commit. Shutdown deadline handling remains
**cooperative**, not hard real-time: publisher calls, callback service,
external ownership adapters and thread joins can block longer than the
requested interval. No deterministic injected-clock late-after-deadline
test or full Driver-vs-observer concurrent publish/commit latch test was
completed in this slice.

### Source-aligned follow-up verification

| Local verification | Result | Qualification |
| --- | --- | --- |
| `dev-debug` CMake build and CTest | **132/132 PASS** | Full preset, final Native test inputs |
| `ci-fast` CMake build and CTest | **132/132 PASS** | Full preset |
| `ci-sanitize` CMake build and CTest | **132/132 PASS** | ASan/UBSan preset |
| `full-native-dev` CMake build and CTest | **149/149 PASS** | Includes native messaging-adapter fixtures |
| Isolated GCC 15.2 ThreadSanitizer | **80/80 PASS** | Five selected suites, halt-on-error, no race report |
| Changed-line Google format | **PASS** | `git clang-format --diff 491c9c01` found no delta |
| Whitespace errors | **PASS** | `git diff --check` |
| LLVM 21 `clang-tidy` (report-only) | **Exit 0, no errors, with warnings** | Six changed Native translation units; 556 `warning:` lines in the final report, not warning-free |

The final ThreadSanitizer pass used ignored `out/build/gate-a-tsan`,
`-fsanitize=thread -fno-omit-frame-pointer -O1`, and
`TSAN_OPTIONS=halt_on_error=1`; the final run rebuilt changed sources and
executed the five selected
`MatchingRuntimeSupervisorTest`, `MatchingPartitionRuntimeDriverTest`,
`PartitionReplayCoordinatorTest`, `DisruptorSequencingTest`, and
`MatchingRuntimeTest` suites. Third-party dependencies were not all
instrumented. A final report-only `clang-tidy` pass was executed after the
behavioral changes (with only two subsequent changed-line wrapping edits
in the last test), and returned zero parser/compiler errors but 556
`warning:` lines, versus 545 lines in the earlier interim scan. These
warnings are not adjudicated or resolved by this change; exit code zero
must not be interpreted as a warning-free quality gate.

The remaining work beyond this local Native scope is broker-connected
fatal/late-ACK behavior, multi-output async shutdown under real Kafka
callbacks, absolute wall-clock deadline proof, full-driver deterministic
concurrent failure injection, full-stack sanitizer coverage,
Kubernetes/Lease deployment testing, `./gradlew verifyAll`, and Hosted CI.
No Docker, canonical kind cluster, registry, or Hosted CI resources were
changed; no remote Git push or issue-status mutation was performed.
