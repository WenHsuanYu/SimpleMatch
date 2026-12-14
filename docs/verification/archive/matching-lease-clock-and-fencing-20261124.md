# Matching Lease clock and fencing implementation review (2026-11-24)

Status: **local implementation and tests; isolated handover verification incomplete**.
Baseline: `master` HEAD `0693ba515ce286754338b5df7beb58f4bdeb5021`.
This note describes uncommitted work on that baseline; a green local suite
is not a Kubernetes Lease or Kafka broker handover certificate.

**Scope decision (2026-11-24):** Local hardware cannot support the full
production-scale topology. This does not cancel equivalent small isolated
correctness tests (one partition, two logical owners, one broker).
Do not deploy to, change, or fault-inject production, the canonical live kind
cluster, or its registry. Remaining correctness work is restricted to local
tests, deterministic simulation, and separately owned disposable isolated
Kubernetes/Kafka environments. Cancelling live validation does **not** waive
any correctness invariant or permit unsafe automatic takeover.

## Decisions applied

1. **A:** Deadline is five seconds after the last successfully validated
   renewal; `allows_processing`, external-effect admission and status use
   a clock sample under the Permit revocation mutex, independent of observer
   callbacks. Late confirmations cannot resurrect a fenced runtime.
2. **B:** Linux `CLOCK_BOOTTIME` is the selected clock, with an injected
   monotonic test clock and fail-closed behavior on clock failure/backtracking.
   Suspend semantics, rate bounds, CPU cost and kernel integration still need
   validation in local or isolated Linux test environments; there is no
   unverified fallback to `steady_clock`.
3. **C:** A foreign holder's client-written `renewTime` is no longer an expiry
   authority. The candidate records a full fresh GET observation and waits
   a locally measured pinned 15 seconds plus an *externally certified* margin;
   any GET error, changed record, UID/version or backwards time resets it.
   UID and `resourceVersion` are conditional JSON Patch `test` operations.
   The PATCH result and a freshness bound (starting before `renewTime` was
   formatted) must still be valid **inside Permit confirmation under mutex**.
   A valid 2xx response alone does not grant ownership.
4. **D:** Existing Kafka at-least-once ACK-before-commit, deterministic replay
   and two Matching SPSC rings remain unchanged. Late async ACK/submit no longer
   marks outputs completed after ownership loss. Market Data Projection now
   advances its contiguous checkpoint when a byte-identical duplicate event
   is replayed at the next Kafka offset, without repeating business output.
   This is **not** proof of safe inter-owner Kafka side effects.
5. **E:** Session identity remains the original deterministic
   `trading_day + "-regular"`, preserving V1 `eventId`/`tradeId` byte hashes.
   Kubernetes keeps the version-conditional PATCH choice (JSON Patch instead
   of previous merge PATCH). Static mode uses an explicitly separate permit
   and is rejected when Kubernetes or explicit production markers are present;
   its environment flag is **not** external proof of process exclusivity.

## Source-aligned local verification

- Permit: fake clock RED->GREEN for `t=5s`, last confirmation reset, observer
  failure, unusable/backwards clock, mutex contention and delayed first
  acquisition response. First-acquisition freshness is checked again inside
  Permit after HTTP response validation, not just immediately before it.
- Lease candidate: changed foreign record resets wait; untrusted wall-clock
  expiry cannot grant takeover; UID/RV/holder/duration/renewal response checks.
  Two additional RED->GREEN tests inspect the actual RFC 6902 builder: a
  simulated second writer cannot apply a stale `resourceVersion` precondition,
  recreated Lease UID is rejected, and own-holder renewals preserve the
  transition counter. This in-memory simulation **does not validate** actual
  API-server atomic PATCH semantics.
- Coordinator: RED->GREEN for late async delivery and submit after fencing.
- Market Data: PostgreSQL-backed RED->GREEN test for same event ID and payload
  at two Kafka offsets followed by another event; checkpoint remains
  contiguous and no duplicate outbox record is emitted.
- `full-native-dev` full CMake build and CTest: **177/177 PASS** on the
  source-aligned implementation, including both new JSON PATCH tests.
- `dev-debug`, `ci-fast`, and `ci-sanitize` full CMake builds and CTest:
  **153/153 PASS each**, all on the final source-aligned implementation.
  Messaging adapter tests are only included in `full-native-dev`.
- `git clang-format --diff HEAD -- matching-engine` and `git diff --check`:
  **PASS** after changed-line formatting; no full-repository reformat.
- `:services:market-data-projection:check`: **PASS** (including PostgreSQL
  integration tests, Checkstyle, PMD and SpotBugs).

## Isolated verification gaps and safety limitations

1. **No isolated real Kubernetes API-server concurrency verification.** Use
   a disposable, independently owned test environment to check competing
   writers, JSON Patch atomicity and conflicts (409/422),
   UID deletion/recreation, ambiguous/lost/late 2xx, clock offset/rate,
   stale cache and watch gaps. Never test against live resources.
2. **No certified takeover margin.** `MATCHING_LEASE_TAKEOVER_SAFETY_MARGIN_MILLIS`
   is unset in deployment; a newly created Pod seeing an existing held Lease
   remains `NOT_READY`, favoring safety over automatic recovery. Specifying
   an arbitrary margin is not a safety proof; automatic replacement is not
   verified for safe automatic recovery as currently configured.
3. **Kafka cross-owner exclusion is disproved at the broker boundary.** `rd_kafka_producev` may have
   queued old Pod output before fencing, and a delayed `rd_kafka_commit` using
   the old direct-partition Consumer Group can arrive after a new owner commits
   a higher offset. Inbox event-ID deduplication prevents duplicate *local*
   effects for identical payloads but does not prevent stale offset regression
   or arbitrarily late reordered new/old outputs. Do **not** assert D's no-loss,
   no-duplicate-business-effect and correct-order guarantee without end-to-end
   broker/sink tests and an actual exclusion mechanism.
4. **Static process exclusivity needs independent enforcement.** A boolean
   flag or an environment marker alone is not an externally certified lock.
   The checked-in deployment manifest uses `MATCHING_LEASE_MODE=kubernetes`;
   enforce the mode and singleton rule by policy without accessing the live
   deployment.
5. **No real-online-environment verification is planned or authorized.**
   Remaining Kafka two-owner fault injection and clock/latency measurements
   must run only in local or disposable isolated environments. Hosted CI
   remains unverified in this implementation slice.

The normal fixed partition mapping, Kafka ACK-before-commit, at-least-once
deterministic replay and double SPSC ring topology were preserved. No secret,
canonical cluster, registry, deployment or remote Git action was performed.

**L2 continuation (2026-11-24):** The owner selected L2 for detailed
design and isolation testing before production implementation. See
the [Matching Local safety and future certification plan](../../plans/matching-local-safety-and-verification.md)
for current scope; the [dated Kafka broker report](matching-kafka-transactions-l2-20261124.md)
records reverse producer fencing
and Consumer Group generation behavior. L2 is not yet handover-certified.

## Real Kafka counterexamples (2026-11-24)

Disposable `apache/kafka:4.3.1`, image ID
`sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837`,
one partition, replication factor one, Java client 4.2.1, two independent
actors, 2 GiB container limit and 2 CPUs; observed broker memory 402.9 MiB.
The prior run exited zero and removed its run-owned container. The retained
log at `out/verification/lease-d-lab-20261124/broker-fence-witness.log`
was reread during this review:

```text
PRODUCER_WITNESS offsets A-first=0 B-replay=1 B-next=2 A-late=3
COMMIT_WITNESS B-committed=4 A-late=2 persisted-offset=2
EVENT_LOG_WITNESS 0:id-100,1:id-100,2:id-101,3:id-100
```

Reproduction contract: create a fresh one-partition topic on an isolated
broker. Two nontransactional producers with idempotence enabled and acks=all
send, waiting for each ACK, A:100, B:100, B:101, A:100, with identical keys
and payloads for event 100. Read the partition from offset zero and assert
the four records above. Two consumers with the same group ID, manual
assignment to partition zero and automatic commits disabled commit next
offsets 2, 4, 2 respectively (A, B, A); a separate inspector reads 2.
The original temporary Java fixture was removed; this is a reproduction
specification, not an already installed regression test. The experiment
models a delayed client call, not an intercepted native in-flight request
or a complete two-Pod handover. Physical log duplicates are established;
duplicate trades, lost business data and full downstream failure are not.

Source correspondence: `rdkafka_runtime_adapter.cpp:479-508,555-597`
configures per-producer idempotence and calls producev without a stable
transactional identity. Lines 191-239,273-284 use manual assignment and
unconditional commits. `matching_partition_runtime_driver.cpp:317-348`
admits effects locally, not at the broker. A regressed broker offset can
invalidate a newer PVC baseline under the recovery checks in that file
at 203-247 and `partition_replay_coordinator.cpp:970-977` (conditional
source-derived consequence, not a reproduced runtime failure).

## Conditional clock bound and ownership contention

Let a be the minimum old-owner clock rate, b the maximum contender clock
rate, both relative to physical elapsed seconds. Let E be a certified
upper bound in physical seconds for residual observation/visibility
uncertainty. Under consistent GET, conditional PATCH, no unobserved
mutations, and the current five-second preparation-to-confirmation and
five-second confirmation-to-admission limits, require
`(15 + M)/b > 10/a + E`, or `M > 10*b/a + b*E - 15` (seconds), with
a nonnegative margin and strict inequality including measurement error.
This is a sufficient conditional admission-exclusion bound, not a measured
deployment margin. For a=0.5, b=1, E=0, M must exceed five seconds.
Without certified rate and uncertainty bounds there is no certified numeric
margin. Sampling a local clock does not establish a worst-case fleet bound.

Two contenders using the same UID/RV must not both successfully mutate that
version. Real API-server testing remains open; test competing PATCH, lost
response, recreation, renewal during observation and stale requests.
An empty holder after previous ownership is not proof of quiescence: the
current immediate-claim path can overlap an old five-second permit if the
holder is externally cleared. Distinguish proven virgin initialization from
ambiguous clearance. Shared patch RBAC is not Byzantine fencing.

No finite wait excludes an arbitrarily paused already-admitted operation.
Even perfect CAS and clock bounds do not close either Kafka counterexample.

## Architecture decision pending

- L0: existing local permit plus deduplication is insufficient for the strict
  contract; no automatic handover signoff.
- L1: nontransactional output plus server-enforced monotonic authoritative
  checkpoint and ownership generation, with complete sink-side ordering and
  deduplication. Kafka commits must be advisory or separately fenced. An epoch
  header alone is not enforcement. Physical stale appends remain possible;
  this option cannot satisfy a strict broker-log exclusion requirement.
- L2: stable transactional identity per logical partition, broker producer
  fencing before new publication, transactional output and input offset
  advancement, read_committed consumers; remove independent unfenced manual
  commits and verify group metadata, recovery baseline and transaction aborts.
  Producer epoch alone cannot fence a separate manual offset commit. FIX and
  database effects still require independent business idempotence.
- L3: externally enforced termination and broker-side quiescence before
  takeover; process deletion alone cannot prove queued requests are drained.
  An unreachable node requires a trusted fencing mechanism or no takeover.

No replacement is implemented or authorized by this report. Acceptance
requires separate broker exclusion/checkpoint tests, downstream causal-order
and replay tests, and real isolated Lease contention tests. The prior local
suite results are not upgraded to end-to-end PASS by these counterexamples.
