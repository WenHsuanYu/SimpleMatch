# Matching deterministic differential audit — 2026-11-24

## Evidence and scope

HEAD `0693ba51` plus existing shared WIP; Native offline verification only.
The tests operate on decoded CoreCommand inputs and encoded Kafka records,
not two live Kafka consumers. Strict Lease P0 remains BLOCKED.

`matching-engine/tests/matching_event_encoder_test.cpp` adds three tests:

- `ReplayMatchesEveryCommandAcrossSeededPauses`: fixed workload seed
  `0x20261124`, pause seed plus one, two independent cores and encoders,
  64 generated limit orders (ROD/IOC/FOK), cancellations, two instruments,
  open/close barriers. A selected 50-microsecond sleep precedes replay
  processing at command boundaries. Compare per-command result, ordered
  records (key/value bytes, partition, input offset, output index), and
  state checksum. This does not exercise concurrent runtime interleavings.
- `RestingCapacityIsAnExternalReplayInput`: same context and two buy orders,
  capacity 1 versus 2. Second result is OrderBookFull versus Applied;
  zero versus one event, and one versus two resting orders.
- `AssignedInstrumentOrderDeterminesCloseOutputOrder`: same instrument set
  reversed in constructor, same commands and deliberately reused context.
  First close event retains its ID but changes payload. This bypasses real
  artifact validation and is not evidence of divergence with identical
  validated artifact bytes.

`matching-engine/tests/matching_partition_runtime_driver_test.cpp` adds
`SameRawCommandLogProducesIdenticalEventsAcrossAsyncAckSchedules`. It sends
identical *raw* `AssignedCommandRecord` key/value/offset sequences to two
independent, threaded Drivers with independently constructed Coordinators,
Cores, Consumers and asynchronous Publisher fakes. Open at offset 10, two
resting sells at 11–12, one buy filling both at 13 (two ordered trades),
a nonexistent-order cancel at 14 (zero output), and Close at 15 (zero output).
Seeded yielding and deliberately distinct ACK delay floors (0 versus 10
service steps) exercise background-writer/drain progress and ACK scheduling.
The test compares all four logically persisted records byte-for-byte and
by source offset/output index, a per-step commit upper bound derived from
ACKed contiguous outputs, final commit next-offset 16, and final Core
state checksums. Broker delivery remains simulated, no real Kafka records
or downstream side effects are involved. It does not assert identical
intermediate commit traces, which can differ under distinct ACK schedules.

## External input inventory

| Input | Source | Boundary |
| --- | --- | --- |
| Ordered instrument assignments | matching_main.cpp:337–356; deterministic_matching_core.cpp:329–351,647–668 | Must preserve exact validated artifact order; close output depends on it. |
| Resting capacity | matching_main.cpp:194–198,452–481; deterministic_matching_core.cpp:484–505 | Business admission depends on configuration. Current pinned identity does not include capacity. |
| Distinct-command/pending/ring capacity | partition_replay_coordinator.cpp:373–390,467–518; matching_main.cpp:473–481 | Can affect successful prefix, progress or fail-closed behavior; not proven to alter successful-prefix bytes. |
| Locale | deterministic_matching_core.cpp:29–37,216–229 | C locale-sensitive character normalization; divergence not tested. |
| Image/schema/session/context | matching_main.cpp:452–481; partition_replay_coordinator.cpp:1023–1035 | Pin identical binaries, algorithm, schema and context. Cross-version equality not established. |
| Kafka lineage, partition, retained baseline | matching_partition_runtime_driver.cpp:203–269; partition_replay_coordinator.cpp:320–371 | Same ordered raw inputs and starting state required. |
| Clock, scheduling, Lease and ACK timing | matching_runtime.cpp:63–98; matching_runtime_supervisor.cpp:399–497 | Affect progress and external-effect admission; arbitrary runtime interleavings and publication traces not verified. |

Core uses logical arrival order, integer arithmetic and deterministic UUID
bytes (deterministic_matching_core.cpp:73–151,179–201,568–584).
Encoder IDs and serialization are deterministic (matching_event_encoder.cpp:
86–107,223–229). No direct wall-clock or RNG field was found in this path.

## Capacity pinning decision boundary

`matching_main.cpp:164–199` loads resting capacity from an environment
variable, while `matching_main.cpp:452–463` builds `PinnedMatchingIdentity`
from artifact/session/routing/image/schema fields and separately constructs
the Core with the environment-derived resting capacity. Coordinator validation
(`partition_replay_coordinator.cpp:1023–1035`) does not compare that capacity.
The image digest identifies the binary image, not the Pod environment. Thus
neither matching image digest nor current Open Barrier proves equal capacity
between two Owners. A mismatch is a proven *admission* divergence, not a
general proof of same-config nondeterminism.

The minimum safe production follow-on is a **startup/recovery** comparison
against one immutable, session-authoritative execution configuration (at
least resting capacity), before accepting Open/retained commands. Either
bind capacity to the artifact's existing content identity under an explicit
versioned artifact contract, or version the Open Barrier/session pin with an
execution-config fingerprint. The former needs artifact schema/generator
compatibility work; the latter needs cross-service protocol migration. A
mere local env-default assertion would not establish cross-Owner agreement.
No per-command validation or Core hot-path work is justified by this audit.

## Reproduction and results

- `out/build/full-native-dev/simplematch-matching-capacity-benchmark --warmup 1 --iterations 3 --maximum-resting-orders 16`
  ran twice: each PASS, 150 books, 900 measured commands and events,
  zero lost/rejected commands or duplicate IDs. Each run compared full
  serialized event bytes against its replay. Cross-process checksums:
  event `54499b150c085791`, serialized `d516ce2e6c846032`, state
  `ccb2c363127c11dc`.
- `cmake --build out/build/full-native-dev --target simplematch_matching_ingress_tests --parallel 2`
  PASS; `MatchingEventEncoderTest.*` 11/11 PASS.
- `ctest --test-dir out/build/full-native-dev --output-on-failure --parallel 2`
  185 registered, 183 passed, 2 opt-in broker tests skipped, zero failures.
- `git diff --check` PASS. No production code changed for this audit.
- Driver raw-log differential test PASS; 100 consecutive repeat runs PASS
  (`--gtest_repeat=100 --gtest_brief=1`). One preliminary assertion that
  probabilistic ACK schedules must produce an ordered delay difference failed;
  the test schedule was corrected to enforce distinct minimum ACK delays.
  No production defect was discovered by that test refinement.
- `ci-sanitize` compiled and ran the four added differential/negative tests:
  4/4 PASS, no reported sanitizer findings. This is not a TSan run.

## Conclusion

Conditional Core/Encoder determinism is supported for tested workloads.
Kafka-log-only determinism is not established: capacity must be pinned,
and exact validated artifacts and replay baseline must be preserved.
State checksums are not formal state equivalence proofs. Offline raw-record
Driver/Coordinator differential is now covered by a bounded, representative
threaded scenario; arbitrary writer interleavings, producer retry ambiguity,
live Kafka replay, cross-platform/locale testing and strict ownership
fencing remain separate acceptance gaps. Do not use these results to relax
P0 or remove raw-payload conflict detection.
