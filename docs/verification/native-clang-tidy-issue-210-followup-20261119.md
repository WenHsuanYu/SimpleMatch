# Native clang-tidy follow-up — Issue #210

This note describes a narrow local remediation after the source-pinned advisory review.
Its comparison point is `2a711ac5`; it does not modify the immutable historical ledger
`native-clang-tidy-issue-210-hosted-20261117-sites.csv` or claim that all diagnostics
are fixed in the current source.

## Source-specific changes

The pinned ledger contains 956 reviewed sites: 461 confirmed style findings, 487
context-reviewed but unresolved sites, and 8 potential defects left unverified at the
pinned source. These are **historical classifications**, not a fresh current-source
clang-tidy run. The follow-up replaces 13 single-mutex `std::lock_guard` declarations
with `std::scoped_lock`: eight in `matching_runtime_supervisor.cpp` and five in
`partition_ownership_permit.cpp`. Each preserves the same mutex, lexical lifetime,
variable name, and surrounding state/notification order. Both `.cpp` files explicitly
include `<mutex>`. No public ABI, Kafka event, or lock ownership contract changed.

A separate real correctness risk was found in
`MatchingRuntimeSupervisor`'s CPU affinity parser: `0-2147483647` could expand a
huge vector before later native `CPU_SETSIZE` validation. The parser now rejects any
parsed CPU ID above `CPU_SETSIZE - 1` on Linux **before** range expansion. The
non-Linux parser retains an explicit 0–1023 bound even where affinity cannot be
applied. Public-constructor regression tests exercise the native maximum, first
unsupported single CPU and range, and the very large range.

## Verification and residual risk

The CPU constructor test initially failed for CPU IDs at `CPU_SETSIZE`, then passed
after the bounded parser change (test-first RED/GREEN from the local session). The
focused CPU/supervisor/ownership tests passed **7/7**. Full current-source Native
CTest passed **105/105**, and ASan/UBSan CTest passed **88/88**. Changed-line
`git clang-format --diff --commit 2a711ac5` and `git diff --check` were clean.

The 13 style changes are a bounded subset; the original 956-site adjudication does
not become a current-source fixed-count ledger merely because these sites changed.
Remaining correctness/ABI/ownership questions need independent source-specific
investigation. No bulk auto-fix of the 487 historical unresolved rows was attempted,
and no fresh source-wide clang-tidy run, GitHub Issue change, or CI run is asserted.

## Bounded benchmark CLI parser follow-up

The historical advisory investigation also identified a separate input-validation risk
in the Matching capacity benchmark. Its `strtoull` parser accepted `+1` and a leading
space, and could accept negative or overflowing values as `SIZE_MAX` on a 64-bit host.
The benchmark now parses unsigned decimal values directly into `std::size_t` with
`std::from_chars`. It rejects signs, leading whitespace, zero, incomplete input,
and representational overflow before constructing the benchmark workload.

The new public-CLI CTest first failed because `+1` was accepted. After the parser
change, the same test passed. It also checks leading whitespace. Both cases use
small benchmark inputs, so a future parser regression cannot launch a large workload.
Separate manually bounded commands checked `-1`, `18446744073709551616`, `0`, `1x`,
and an empty value. Each returned the expected argument error with exit code 2.

For this focused change, `full-native-dev` CTest passed **106/106**, `ci-sanitize`
CTest passed **89/89**, and offline `manifestCheck staticAnalysis` passed. This is
not a complete-source clang-tidy rerun or a deployed runtime certification.
Large but representable positive iteration counts remain a separate workload-sizing
concern; this parser fix does not set a maximum benchmark-memory budget. The original
956-row review counts remain source-pinned historical classifications.

## Full-side ROD limit admission correction

Current-source review also identified an order-book capacity error. A ROD limit order
was rejected when its own resting side was full, even if opposite-side liquidity
could fill the incoming order completely without adding a resting order. A public
Matching Core test reproduced this rejection before the correction.

The Core now checks crossing liquidity without changing the order book when the
incoming ROD limit order might need a resting slot. A fully fillable order proceeds
through the existing trade path. If the remaining quantity would require a slot on
the full resting side, the Core rejects the whole command before any trade or book
change. The same bounded, subtraction-based preflight also preserves FOK's existing
all-or-nothing rule. No public C++ ABI or serialized event format was changed.

Focused tests cover a completely filled BUY, its symmetric SELL case, and a partial
crossing that must preserve its previous state checksum. The original failing case
changed from RED to GREEN. Current-source `full-native-dev` CTest passed **109/109**,
`ci-sanitize` CTest passed **92/92**, and the rebuilt opt-in local capacity target
passed **5/5** with its historical event and state digests unchanged. Offline
`manifestCheck staticAnalysis` passed. The 150-book high-template workload was not
rerun, and staging/production deployment is not part of these results.

## Supervisor terminal-state race correction

The Matching Core has one writer, but its Supervisor state is shared by the
submission thread, writer thread, and ownership observer. The pre-existing
`submit()` backpressure path performed an unconditional state store after its
earlier `kRunning` check. A test using bounded condition-variable gates
reproduced `kFailedClosed` being replaced by `kBackpressured`, followed by the
writer replacing the first failure reason with `MATCHING_OWNERSHIP_LOST`.

Three running/backpressured transitions now use atomic compare-and-exchange
instead of unconditional stores. Only an observed active state may be changed;
the writer does not issue an atomic read-modify-write when the target state
already matches. `kFailedClosed`, `kStopped`, and `kQuiescing` cannot be
overwritten by these paths. The control-plane correction does not alter the
SPSC ring publication protocol, one-writer Core, Kafka offsets, or wire events.

The regression was RED on the original code and GREEN after the correction;
100 bounded repetitions passed. Current-source Native CTest passed **110/110**,
and ASan/UBSan CTest passed **93/93**. These tests establish the named terminal
state invariant, not an equivalence certification with the complete LMAX
Disruptor's sequencer, barriers, or consumer dependency graph. A separate
review is needed to establish concurrent producer ownership and the ordering
of command admission against terminal shutdown; no live cluster was exercised.

## 2026-11-20: current-source advisory report and Lease renewal gate

Before the next source change, the full `full-clang-tidy-report` preset built
successfully against clean `master` at
`daf1e0598086c0738930c03513f4adeca26a37b7`, using LLVM clang-tidy 21.1.8.
The report contained **3,754 emitted owned-source warnings**, **1,230** distinct
`(repository path, line, complete check tag)` sites in **44** owned files,
**42** check-tag kinds and **zero** Clang errors. The report SHA-256 is
`23f0d8517d915bf5c51c50be72dc6ce7cc721c4b1fad3d74a414f9ba8be8fe7f`.
These counts represent warnings, not confirmed defects. The current policy
already excludes `modernize-use-trailing-return-type` in deference to Google
leading-return style; unlike the original 956-site Hosted LLVM 21.1.6 scan,
the sources and effective policy have changed. Only 268 historical site keys
were backed by byte-identical current source blobs; 267 of those appeared in
this run. Do **not** subtract the two totals to infer fixes, false positives,
or the still-actionable site count. The 956-site historical ledger is unchanged.
This report predates the Lease changes below and is not a post-fix baseline.

Independent current-source inspection found a separate five-second Lease
uncertainty correctness defect: `confirm_renewal()` ignored its observation
time and could erase an already elapsed uncertainty period, restore the
`kPermitted` state, and reopen Kafka external-effect admission. A public Permit
test first failed five assertions with a delayed successful observation, then
passed after a narrow C++20 fix under the existing Lease mutex. A second
test independently failed five assertions when a stale observation timestamp
cleared newer uncertainty, then passed after rejecting regressed timestamps.
A third positive test preserves a successful renewal inside the grace period.
The fix preserves the first self-fence reason and refuses further renewal once
`kSelfFenced`. `KubernetesLeaseOwnershipAdapter::refresh()` now evaluates
failed requests at their **completion** monotonic time and passes the
post-PATCH monotonic time to successful renewal confirmation; request-start
time remains the uncertainty anchor for a failed request. The existing
Lease-to-Supervisor short admission lock order and no-I/O-under-lock design
remain unchanged. Matching hot-path event, Kafka offset, and wire contracts
were not modified.

Source-aligned verification after this fix: `dev-debug` **144/144**,
`ci-fast` **144/144**, `ci-sanitize` (ASan/UBSan) **144/144**,
`full-native-dev` **161/161**, and focused GCC ThreadSanitizer **95/95**,
all PASS. Focused public Permit regression tests passed **7/7**. The current
full advisory report remains report-only; no lint blocking gate was added.
The touched-unit clang-tidy command exited 0 with 70 warning lines and
zero Clang errors; these remaining advisories were not bulk-fixed.

**Scope limit:** The corrected Permit rejects expired or stale renewals at
observation/confirmation checkpoints. It does not enforce a hard wall-clock
five-second cutoff while a configurable HTTP GET/PATCH callback remains
blocked: `allows_processing()` and admission currently inspect local state,
not a fresh monotonic deadline, until an observer update completes. A highly
delayed successful PATCH might also acknowledge an old `renewTime` because
the Kubernetes timestamp is still sampled before GET. Strict deadline
enforcement during blocked network I/O and remote Lease-time freshness require
separate design and tests. In addition, the adapter currently treats an
observed **unexpired foreign holder** as renewal uncertainty rather than
immediately terminal ownership loss; a previously confirmed local holder may
remain admitted during that grace window. This conditional exclusivity concern
needs a separately validated adapter-level decision and integration test, not
an assumption of safety from the Permit-only regression. Neither Kubernetes/
broker-connected testing, Hosted CI nor complete `./gradlew verifyAll` was run
for this follow-up.

## Separate selective `[[nodiscard]]` contract remediation

The LLVM 21.1.8 current-source advisory still flagged
`MarketReferenceArtifactLoader::load()` at
`matching-engine/include/simplematch/matching/config/market_reference_artifact.hpp:21`
with `modernize-use-nodiscard`. The focused analyzer reproduced one diagnostic
before changing the declaration and **zero** afterwards, with no Clang errors
on either invocation. The startup caller already checks the returned
`Proceed`/`Stop` decision; all existing fixture tests inspect the result.
Adding `[[nodiscard]]` to this method declaration makes the must-use result
contract explicit without changing its parameters, object layout, binary
identity, Kafka events, or runtime path. The diagnostic belongs to a narrow
C++20 safety-of-use/style category, **not** a proven runtime bug. It does not
resolve the remainder of the 1,230-site current-source advisory inventory.

## 2026-11-20: confirmed foreign Lease holder fencing

The previous Kubernetes Lease GET decision treated an **unexpired, foreign**
`holderIdentity` as ordinary renewal uncertainty. A previously renewed local
permit remained able to admit external effects during its five-second grace
period, even though the adapter had observed a current conflicting holder.
This condition violates ADR 0010's one-owner-per-partition contract if the
old runtime remains active during a holder transfer or abnormal delay.

The regression uses the existing public `inspect_kubernetes_lease_spec()`
plus the narrow, shared `apply_lease_observation_for_patch()` seam called by
the real adapter. Against the original adapter decision, the new test failed
four assertions: no self-fence, wrong terminal reason, admission still open,
and later local renewal still accepted. After the correction, confirmed live
foreign ownership invokes the existing identity-mismatch self-fence under the
Permit mutex, and `refresh()` returns without PATCH. Expired foreign holder
observations continue to the existing resourceVersion-conditional PATCH path;
unknown or malformed Lease facts still report uncertainty rather than
pretending to establish ownership. The focused Lease tests passed **17/17**.
This public policy seam does **not** simulate HTTPS or a live competing Pod.

Across this fix and the scoped advisory changes below, Native CTest passed
**144/144** (`dev-debug`), **144/144** (`ci-fast`), and **163/163**
(`full-native-dev`). `ci-sanitize` passed **144/144** on rerun, but its first
complete run failed **1/144** on the pre-existing
`MatchingPartitionRuntimeDriverTest.CoordinatorDrainFailureIsTerminalInTheSameDriverStep`.
The isolated sanitizer test passed **3/5** repetitions and failed **2/5**;
the failure depends on whether the independent writer drains the queues
before the test's conditional failure injector sees outstanding work.
Do not classify the sanitizer suite as unconditionally stable or mask the
failure by treating one rerun as deterministic acceptance. No related Driver
production or test code was changed in this narrow follow-up. The focused
ThreadSanitizer build passed **95/95** relevant concurrency tests, but its
messaging-disabled configuration does **not** exercise the new Adapter policy
seam; the full-native messaging tests are the direct behavioral evidence.

The already documented remaining Lease limitations still apply: an observer
blocked in network I/O does not provide a hard wall-clock five-second fence,
and comparing client-written RFC3339 times across nodes assumes bounded
clock skew; excessively delayed PATCH can store a stale `renewTime`.

## 2026-11-20: selected clang-tidy automatic-fix pilot

The unchanged current-source LLVM 21.1.8 advisory baseline reports 1,230
unique `(path, line, check tag)` sites; these are **not** all eligible for
automatic fixes. The historical full fix-it inventory had 919 fixable
byte-offset/check identities, 1,777 unique replacement operations, and
34 same-position alternative operations. Those offsets and identities belong
to an earlier source revision and must never be applied wholesale here.

Two single-check, single-translation-unit previews generated **fresh** YAML
and were inspected before applying `clang-tidy -fix`:

- `readability-implicit-bool-conversion`: in
  `src/market_reference_artifact.cpp`, two `std::isspace` conditions produced
  four insertion operations. The isolated automatic fix adds `!= 0`, retaining
  the mandatory `unsigned char` cast and existing whitespace semantics.
- `readability-math-missing-parentheses`: in
  `tests/disruptor_sequencing_test.cpp`, four arithmetic grouping diagnostics
  produced fix-its for only two locations (four insertions). The isolated
  automatic fix adds those parentheses; the other two macro-argument sites
  had no tool-proposed replacement and were inspected and fixed manually.
  Only built-in integer multiplication-before-addition was grouped; the
  Disruptor sequence/ring behavior and expected values did not change.

Afterward, both focused LLVM checks reported **zero** warnings in their
respective translation units, compared with two and four beforehand; both
commands exited 0 with zero compiler errors. This is a **six-site pilot**,
not a report-wide clearance. No `-fix-errors`, fix-all pass, old YAML
reapplication, generated-code mutation or policy change was performed.
Google changed-line formatting and Native suites were checked as above.

Bulk fix-it categories deliberately excluded: trailing-return rewrites
conflicting with the approved Google leading-return policy; `include-cleaner`
with transitive headers and conflicting insertion offsets; aggregate
designated-initializers, `const`/move/value-parameter, ring atomic default
initialization, ABI and callback, Kafka/FIX/protocol identity and domain
magic-number rewrites. All require a source-specific proof, not just a YAML
replacement. Remaining reviewed and conditional findings stay open under #210.

## 2026-11-20: Driver test determinism and two ranges diagnostics

At committed `499db5c5f2002817a9074ce76ee15cabad9f0937`, the existing
`MatchingPartitionRuntimeDriverTest.CoordinatorDrainFailureIsTerminalInTheSameDriverStep`
was independently rerun twelve times under `ci-sanitize`: **11 passed and one
failed**. The previous complete sanitizer suite had failed this same test on
its first pass. Its test-only `FailingDrainPermit` injected Coordinator
failure only when `MatchingRuntime::input_size()` or `output_size()` was
nonzero. These are instantaneous Disruptor ring occupancies: the writer can
dequeue an input and drain its output independently before the Driver thread
checks them. Absence of queued frames is not evidence that an accepted input
has been published or committed.

The replacement test fixture uses the **public Coordinator status**
`pending_input_count`, which remains nonzero for the output-producing order
until its publication is acknowledged. The fixture temporarily disarms the
test-only permit before querying `status()`, because that query computes
`next_commit_offset()` and reenters `allows_processing()` on the same Driver
thread. A permit query from the writer thread does not touch this
Driver-thread-owned injection flag. This
preserves the original public Driver assertions for immediate failed-closed
status, stable reason, no publication, and no new Kafka input commit without
modifying Driver or Matching production behavior. After the change, **100/100**
source-aligned focused `ci-sanitize` repetitions passed, with **0 failures**.
This demonstrates repeatability across these executions, not a proof for
every possible scheduler interleaving.

Two more narrow LLVM 21.1.8 `modernize-use-ranges` advisories were reviewed
from fresh `-export-fixes` YAML. In `src/matching_command_decoder.cpp`, the
single `std::all_of(value.begin(), value.end(), predicate)` site was changed
using three inspected automatic replacements to `std::ranges::all_of(value,
predicate)`. In `src/matching_runtime_observation.cpp`, a second canonical
SHA-256 validator was changed by hand because that TU's auto-fix export also
proposed edits to the unrelated shared `disruptor.hpp` and an unnecessary
`<algorithm>` insertion. Both retained their exact unsigned-character
predicate, fixed 64-character length condition, C++20 behavior and
no-allocation semantics. Focused post-change analysis reported **zero**
`modernize-use-ranges` warnings at the two owned `.cpp` sites; the existing
Disruptor header warning remains intentionally untouched.

The source-aligned four Native CTest presets passed: `dev-debug` **144/144**,
`ci-fast` **144/144**, `ci-sanitize` **144/144**, and `full-native-dev`
**163/163**. A focused GCC ThreadSanitizer run passed **95/95** matching
concurrency tests. No new warning suppression, checker-policy change, broad
fix-it application, production semantics, or external broker/Kubernetes run was
included. This result is another bounded pilot, not closure of the #210
source-current advisory inventory or a `verifyAll` acceptance run.
