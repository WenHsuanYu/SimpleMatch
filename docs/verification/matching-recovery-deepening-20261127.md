# Matching recovery deepening — 2026-11-27

## Scope and implementation

Behavior-preserving refactoring against the actual shared working-tree
baseline at HEAD `7c9d76d1`. The baseline includes earlier uncommitted Native
changes. The accepted design is Q1–Q14 and AC1–AC10 in the run-owned evidence
directory `out/verification/recovery-deepening-20261127/acceptance.md`.

`partition_recovery.cpp` owns the private Coordinator recovery preparation
and execution policies, validated half-open ranges, latest valid Open Barrier
discovery, and one bounded traversal. The Driver owns the startup gate,
Supervisor, drain callback, and consumer seek. A startup-local plan owns its
pinned baseline and coordinates; it grants no ownership permission. A verified
completion is distinct from a raw legacy callback result. The public recovery
interfaces and their failure/result mapping remain unchanged.

The shared traversal validates batch capacity before visiting records and
validates offset continuity one record at a time. It preserves partial
execution, short nonempty batches, reader arguments, scan/replay order, and
exception propagation. The existing two SPSC rings, single writer, output
suppression, local ledger restoration and publication-before-commit are not
replaced. No new journal, snapshot, broker round trip or port is introduced.

## Preserved correctness questions

This section records the historical behavior-preserving refactoring baseline. The subsequent
[Recovery Correctness & Legacy Contract Retirement](matching-recovery-correctness-20261127.md)
changes these contracts deliberately; the characterization below is not the current behavior.

ADR 0009 requires replay through the Kafka committed boundary without
republishing those completed effects. The current valid but stale PVC path
uses the PVC's inclusive committed offset instead. The Driver characterization
uses PVC last 11 and broker next 14: startup reads `[10,12)` and seeks 12;
subsequent live steps publish inputs 12 and 13 and commit next offsets 13 and
14 in order. This is evidence from a local consumer/publisher fake, not a real
broker crash or downstream duplicate-business-effect certification. Fix the
boundary policy separately; do not redefine the ADR to match this behavior.

Legacy direct recovery also preserves its existing raw callback result and
borrowed baseline completion semantics. The latter was caught by independent
Spec review, reproduced as a regression against the first refactor, and
repaired without changing production plan ownership.

## Evidence boundary

The run directory retains the before/final source manifests, exact review
patch, baseline and characterization logs, and the review regression RED/GREEN
logs. Local native test reports use a recovered dependency prefix rather than
the named vcpkg CI presets. No real broker, complete-local `verifyAll`, strict
owner-authority certification, or staging/production promotion is implied by
these tests.

| Check | Result |
| --- | --- |
| Original Debug | 194 passed, 2 broker tests skipped |
| Characterization with original production | 208 passed, 2 skipped |
| Final Debug | 209 passed, 2 skipped |
| Final ASan/UBSan | 209 passed, 2 skipped |
| Final TSan selected ownership/recovery/runtime/Disruptor suites | 134 passed |
| Actual added-line Google formatting | No residual diff |
| Advisory clang-tidy 21.1.8 | Exit 0; 33/33 handwritten translation units; zero errors |
| Final independent Spec and Standards reviews | No remaining P0/P1/P2 findings |

The fifteen added tests include fourteen baseline characterizations and one
review regression. The first characterization build failed on an uncaptured
local constant in a test lambda; the retained failed build log is not a RED
behavioral result. The review regression failed against the first refactor
and passed after restoring the legacy completion semantics. The final source
manifest covers 52 Native/CMake paths, including the new translation unit.

The analyzer reported 1,198 unique owned file/line/column/check locations,
including 14 in `partition_recovery.cpp`. These are advisory findings, not a
clean-lint or Hosted CI result. The new translation unit's findings concern
direct include hygiene, enum storage size, and a visitor forwarding reference;
the visitor is invoked repeatedly, not forwarded to a consuming operation.
The changed test lines also have fixture visibility, test literal and
complexity findings. No suppression or analyzer policy change was made.
Further lint-only cleanup is separate from this verified refactoring slice.

### Resumption audit

The final 52-path manifest and the original 51-path frozen manifest were
rechecked against their corresponding files. Both matched. The previous
Lease-policy analyzer run covers the exact 51-path Native baseline, with
the same `.clang-tidy` policy, but only 18 translation units. The final
analyzer covers 33. `diagnostic-comparison.csv` and
`diagnostic-comparison.txt` in the Recovery evidence directory compare the
common scope using unchanged-line mapping and exact column, check and
message matches. Of 1,204 distinct site-and-message combinations, 861
match the baseline, 53 are unmatched in the common scope, and 290 are
unmatched in the additional scope (including 14 in the new Recovery
translation unit). Without a complete before run at the same 33-TU scope,
the unmatched counts are not a proven net diagnostic regression. The
location-only count remains 1,198. There are 67 distinct warning sites on
added or changed lines, including the 14 in the new translation unit;
these include moved code and are not necessarily new causes. No lint
suppression, toolchain upgrade or CI policy change was made.

Two additional one-off public-seam probes passed against both the original
frozen production source and the final Debug library (2/2 on each):
ownership revocation at the end of discovery prevents the second replay
read and writer callback; a raw failed callback after a completed Open
Barrier preserves the completed prefix and does not restore the committed
watermark. The isolated original-source build and final link used the same
probe source, with no live source or permanent test modifications. The
probe patch, build/run logs, hashes and provenance are retained in
`resumption-probes/`. Temporary source copies and binaries were removed.

Graphify 0.9.76 was located through its existing absolute executable path.
`graphify update .` completed with exit 0, rebuilding the code graph to
13,125 nodes, 38,811 edges and 590 communities. The updated graph contains
25 nodes sourced from `partition_recovery.cpp`. The log is retained as
`graphify-update.log`. This is a structural code update, not a semantic
documentation re-extraction or LLM community-label refresh.

## Acceptance summary

| AC | Result and evidence |
| --- | --- |
| AC1 | PASS: private preparation/execution; shared traversal and legacy facades. |
| AC2 | PASS: typed offsets, checked half-open range, owned plan; representable-end tests. |
| AC3 | PASS: Driver controls gate, drain, seek and failure mapping; startup and seek traces. |
| AC4 | PASS (preservation): baseline selection, discovery, no-fallback and stale PVC traces. |
| AC5 | PASS: exact bounded reader calls, short batches, gap and oversize tests. |
| AC6 | PASS: guard precedence, original exceptions, partial progress; review alias regression and supplemental ownership probe. |
| AC7 | PASS: verified completion separate from raw stop; watermark/seek tests and supplemental failed-callback probe. |
| AC8 | PASS: replay suppression, duplicates, deterministic bytes, ACK-before-commit and ownership regression suites. |
| AC9 | PASS by source review and bounded tests: unchanged runtime topology and adapters; no added recovery-wide cache or round trips. Not a new production-scale memory or latency certification. |
| AC10 | Local verification and independent reviews complete; Debug/ASan/UBSan 209 pass plus two broker skips each, TSan selected 134 pass, formatting and advisory analyzer complete, Retro and code graph updated. Named vcpkg presets, real broker and Hosted CI not certified by this run. |

## Retrospective

- Freeze the actual working-tree source rather than assuming HEAD represents
  the starting point when concurrent work has overlapping Native paths.
- Keep the public-seam characterization gate before applying proposed source;
  it exposed a test compile error without confusing it with behavioral RED.
- Review synchronous callback alias semantics as well as normal runtime
  sequencing when extracting typed plans from borrowed legacy inputs.
- The full analyzer took substantially longer than the focused tests. Retain
  the source-aligned compilation database and analyzer coverage report; avoid
  rerunning unrelated analyzers during a focused iteration.
- No repository-wide rule or skill change is proposed from this single run.
  The first pass could not find Graphify on PATH; the resumption audit
  recovered the installed executable and verified the structural update.
  Check the existing executable path before treating PATH lookup failure
  as an unavailable tool. Compare analyzer coverage before reporting
  diagnostic deltas.
