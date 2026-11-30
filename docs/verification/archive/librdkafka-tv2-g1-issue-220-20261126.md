# #220 — Persistent TV2 G1/A local acceptance record (2026-11-26)

**Scope:** bounded librdkafka transaction-version-2 prototype (G1/T03), not G2
differential certification, G3 lifecycle/failover proof, G4 fencing proof,
SimpleMatch runtime integration, or Production authorization. Source and tests
must be evaluated together; no GitHub closure, push, deployment, or default CI
change is implied by the local results.

## Pinned identities

- Fork root: `/home/alexyu/librdkafka`; upstream `HEAD`
  `c6c9973cf1b25394c58e0cade13a36f386856f77`, existing uncommitted WIP
  deliberately preserved.
- Final tracked source patch (`git diff --binary HEAD`, SHA-256):
  `b89dd499f2ac7d311d9d3375267e683b81c589e57944b460f7fc3d677a129f49`.
  The new fork `AGENTS.md` is still untracked, so is not in this patch hash.
- Final actual linked `librdkafka.so.1` SHA-256:
  `6cbaa7b7a53e6bb49890d5178dfeed7dd35557171b2347679ba8c36adf0a622e`.
- Broker: pinned `apache/kafka:4.3.1`, image digest
  `sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837`;
  official Java client JAR SHA-256
  `dc3d65e3ac811a446184ea1dca0fe9cf957c2d8984dcb4668d01f4b77fc8f50e`.
- Raw local evidence root, Git-ignored:
  `out/verification/g1-t220-acceptance-final-20261126/`.
- Final machine-checked manifest in that directory: `final-source-manifest.json`,
  SHA-256 `b28b015b29135bb3e9f03376589965777c7625f560efa7585ff7d04b2d25a862`.
  It verifies the exact same final source patch, linked library, broker digest,
  official Java JAR, cleanup and result status across all seven live runs.

## Measured G1 behavior

| Path and oracle | Actual result | Evidence under the root above |
|---|---|---|
| Same Native handle, 0/1/N outputs, abort, post-abort commit | `ATOMIC_FIVE_STAGE_PASS` | `final-atomic-console.log` |
| Independent Java `byte[]` key, value and order oracle, plus stable K and terminal decision | `RAW_BYTES_ORACLE_PASS`, stages 1–5 | `final-atomic-bytes-console.log` |
| 32,769 real consecutive commits, one persistent handle and no repeated Init | `ROLLOVER_32767_PASS`: PID 1/epoch 32766 to PID 2/epoch 0, then epoch 1/2 | `rollover-final-console.log` |
| Broker finalized transaction.version=1, required-TV2 | `NEGATIVE_PASS`: no PID or output | `final-required-negative-console.log` |
| Disabled broker verification via independent effective-config check | `EXTERNAL_VERIFICATION_DENIED` before Native | `final-required-verification-negative-console.log` |
| Legacy default mode against TV1 and TV2 | `LEGACY_PASS` for both | `final-legacy-tv1-console.log`, `final-legacy-tv2-console.log` |
| Original native unit tests, mock transactions, native CTest | PASS, shared/static complete `0000`, `0105` mock, CTest `TESTS=0000` | `shared-0000.log`, `static-0000.log`, `shared-0105.log`, `shared-ctest-0000.log` |
| ASan + UBSan, leak detection enabled, full native `0000` | PASS including mixed-partition ACK and rollover cases | `asan-ubsan-0000.log` |
| GCC 15.2.0 GNU11 strict delta, 89 C translation units | **0 new sites, 0 new occurrences** versus pinned upstream | `gcc-strict-summary.json`, `gcc-strict-run.log` |
| Isolated installation and external public API consumer | `PACKAGE_A_PUBLIC_API_SMOKE_PASS`, installed `find_package(RdKafka CONFIG REQUIRED)` | `package-spike/install.log`, `package-spike/run.log` |

All positive/negative Kafka runs used their own RF1, loopback-only disposable
broker, independently obtained official Java results, and returned
`cleanup_verified=true`; no unrelated container/network/volume removals were
reported. Rollover oracle checkpoints were rounds 1, 32765, 32766, 32767,
32768 and 32769, each terminal `CompleteCommit`, K=1 and LSO=HW=0. The
five-stage oracle includes an aborted event in `read_uncommitted` but not in
`read_committed`, and compares exact literal key/value bytes.

## Test-first regressions and engineering constraints

New TV2 tests use only librdkafka's existing `0000-unittests` / `rd_unittest`
registry. GoogleTest, its extra CMake test runner, and test-only external
symbols were removed; the four original CTest invocations still call the native
runner. Permanent instructions are in the fork's `AGENTS.md`, `tests/README.md`
and `CONTRIBUTING.md`.

Observed RED then corrected GREEN include malformed Produce/TxnOffsetCommit
acknowledgements; signed ZigZag under UBSan; EndTxn v5 legitimate PID rollover
at epoch 32766; only a **fully validated, all-partition** broker-negative
`CONCURRENT_TRANSACTIONS` may retry before the *original* absolute deadline.
Mixed success/error, stale or malformed ACK, unknown transport outcome and
late responses remain fail-closed. The new bounded retry backoff does not reset
the absolute deadline. The native `tv2_txnmgr` test family includes actual
EndTxn callback and mixed-partition ACK cases. A separate ignored C model
exhaustively checked 7,372,975 finite PID/Epoch combinations; it is a bounded
model check, not proof of a distributed protocol.

## Limits / release gates

- Effective broker verification is established by **external Java Admin
  preflight**, not inferred from ApiVersions. The fork itself does not attest
  dynamic broker verification configuration: an application/deployment must
  fail closed if the external preflight is absent or fails.
- The cold coordinator can return `NOT_COORDINATOR` with an unknown mutation
  outcome; required mode intentionally fails closed, without unsafe blanket
  retry. Broker isolation or one successful RF1 trace does not prove G2/G3
  coordinator migration or broker-remote append cutoff.
- GCC Strict is a **zero-new-diagnostics delta PASS**, not a clean strict
  build: inherited baseline warnings still make raw `-Werror` compilation
  fail. The GNU90 compatibility run retains one inherited failing TU.
- Both GCC and Clang TSan builds succeeded but TSan runtime crashed while
  librdkafka created background threads. **No TSan race-free result** is claimed.
- A full unfiltered brokerless suite previously reached a bounded 180-second
  timeout. Targeted native/Mock/CTest checks above passed; these must not be
  conflated with a full suite certification.
- This remains a **local, uncommitted** G1 prototype. It does not authorize
  full-Fork release, B/C successors, default CI changes, or a Production gate.
  GitHub Issue #220 can only be marked complete after the responsible human
  accepts these limitations and the reviewed patch/evidence are published
  through the separately authorized workflow.

## Final review status

- **Spec axis:** all measured bounded G1 reference scenarios above pass on the
  exact final library. The dynamic broker-verification limitation, cold
  coordinator unknown outcome, and downstream G2/G3/G4 scope are not inferred
  away by the pass results.
- **Standards axis:** source diff has no whitespace errors, native Make/CMake
  registration remains intact, external test-only ABI symbols are absent from
  the shared library, and 89 original C build translation units have zero
  newly introduced GCC Strict diagnostics. Inherited GNU90/GNU11 failures and
  TSan runtime crashes remain recorded, not reclassified as passing.
- Two independent read-only review worker attempts were made for this exact
  source hash, but neither browser worker started. Their results are therefore
  **unavailable**, not an independent no-P0/P1 signoff. Local source-focused
  review found no additional confirmed P0/P1; formal distributed-state and
  concurrency certification remain out of scope for this G1 prototype.

Authority: [#220](https://github.com/WenHsuanYu/SimpleMatch/issues/220),
`docs/plans/librdkafka-tv2-fork-spec.md` (G1 and GCC Strict gate), and
`AGENTS.md` plus `docs/development/development-workflow.md`.
