# Matching Recovery Correctness & Legacy Contract Retirement

Date: 2026-11-27. HEAD: `7c9d76d12cf726ce17442c7bedaabfc92ccea630`.
This task starts from the actual 52-path Native working-tree baseline of the
[Recovery Deepening](matching-recovery-deepening-20261127.md) task, not the
committed tree. It corrects the two intentionally preserved correctness
problems without changing the PVC format, wire contracts, runtime topology,
or CI policy. ADR 0009 remains the authoritative recovery contract.

## Implementation

- `partition_recovery.cpp`: select Kafka's committed next offset `C` as the
  exclusive recovery end. A valid PVC supplies `O`, the pinned Open Barrier
  locator. Replay `[O,C)` with suppression, validate the exact barrier,
  contiguous completion and no active command, restore `C-1`, and return
  verified `Recovered{C}`. The Driver seeks only after verified success.
  Missing committed records, ahead or invalid PVC metadata and unavailable
  retained history fail closed. Missing PVC discovery retains the existing
  bounded scan. No additional broker round trips or recovery cache.
- `partition_replay_coordinator.hpp` and Driver: `ThreadedRecoveryStepResult`
  is a narrow C++20 enum (`kCompleted` / `kStopped`), distinct from the full
  recovery result. A stopped step records terminal failure without replacing
  an existing reason. Full recovery validation uses the immutable range,
  not a borrowed baseline watermark. Retire the unused threaded retained-scan
  wrapper, make baseline validation private, remove legacy-specific naming
  and retain meaningful public test seams. External C++ callers were not
  verified; the callback type and retired public wrapper are intentional
  source-level contract changes, not data migrations.
- Existing Driver/Coordinator tests now assert correct stale-PVC behavior,
  missing committed suffix failure, typed callback restrictions, false
  completion rejection, stopped-prefix behavior, fixed coordinates and the
  post-discovery ownership guard. Existing EOI, deterministic replay, Lease,
  publication and dual SPSC contracts remain regression-covered.

The observed stale-PVC fixture is PVC last 11, Kafka committed next 14.
Before: read `[10,12)`, seek 12, publish input 12, commit 13. After: read
`[10,14)`, seek 14 with no recovery publication or commit, then publish
the first uncommitted input 14 and commit 15. This is a local fake-adapter
trace, not a real broker crash or downstream exactly-once certification.

## Evidence and acceptance

Run-owned evidence: `out/verification/recovery-correctness-20261127/`.
`acceptance.md` owns A1/A2/B1/B2/C1/C2. The exact five-file source delta in
`review.patch` is +228/-125; all five live source paths match the final task
snapshot. The baseline manifest equals the earlier Deepening final manifest
and verifies 52/52 paths in `before/`. The task final manifest verifies
52/52 in `analysis-source/`. The live integrated manifest also verifies
52/52; it differs from the isolated task snapshot only in the concurrent,
unrelated decoder header/test WIP, preserved throughout. Runtime test evidence
is for that integrated manifest; analyzer evidence isolates the Recovery task.

| Gate | Observed result |
| --- | --- |
| Slice A RED / GREEN | 1 expected behavioral failure / 8 pass |
| Slice B RED / GREEN | 2 expected behavioral failures / 66 pass |
| Full applicable Debug | 213 pass, 2 broker skips, 0 failures |
| ASan/UBSan | 213 pass, 2 broker skips, 0 failures |
| TSan selected suites | 133 pass, 0 failures |
| LLVM 21.1.8 advisory clang-tidy | 33/33 handwritten TUs, exit 0, no compiler errors |
| New diagnostic causes/sites | 0; see comparison below |
| Changed-line Google formatting | Added/changed-line residual empty |
| Structural Graphify update | Exit 0; 13,141 nodes, 38,843 edges, 597 communities |

The RED logs are real assertion failures, not compilation failures. The initial
Debug configuration failed to locate LZ4; the existing recovered dependency
prefix and its RdKafka CMake module path resolved it without global package
changes. The initial Slice B GREEN build failed on two uncaptured test constants;
the corrected build and subsequent behavioral tests passed. The named vcpkg
presets were not certified by these local recovered-prefix builds. The two
broker tests require a separately configured isolated fixture and were skipped.
No actual broker crash/recovery, complete-local `verifyAll`, Hosted CI, Strict
P0 certification, deployment, or production capacity claim follows from this run.

### Zero-new-diagnostic gate

The prior 33-TU Deepening report is an exact task-start Native source baseline.
The source manifests, policy, LLVM binary and runner hashes, and prior report
hash were verified. Every one of the 33 handwritten compilation database
entries matches after relocation of the source root; only the three generated
protobuf entries are omitted from the analysis entry list. The analyzer inputs
are isolated from the parallel decoder correction. `diagnostic-delta.csv`
preserves the strict one-to-one message comparison and
`diagnostic-reconciled.csv` records the final explicit mapping:

| Distinct site/check/message combinations | Count |
| --- | ---: |
| Before | 1,204 |
| After | 1,167 |
| Existing exact or relocated match | 1,166 |
| Existing improved | 1 |
| Removed | 37 |
| New unmatched diagnostic causes/sites | 0 |

The single strict unmatched message is the existing `TestBody` cognitive
complexity warning in the same Stale PVC test at line 1398, column 1. The test
was renamed and its correctness assertions changed; the measured complexity
decreased from 48 to 40 (threshold 25). This is one improved existing warning,
not a newly introduced location or check. The raw unmatched message and its
explicit old-to-new mapping remain in `diagnostic-unmatched.txt` and
`diagnostic-reconciliation.txt`. There is no cancellation of new warnings with
removed ones, no suppression, no analyzer policy change, and no claim of a
warning-free tree or passing Hosted CI. Formatting is restricted to actual
added/changed lines; wider context would reformat unrelated baseline code.

### Review boundary

Author's Spec and Standards review: no actionable P0/P1/P2 finding in the
five-file patch. In particular, the plan normalizes the persisted watermark
to the fixed broker range; the range validates representable signed offsets;
the EOI path is unchanged; typed callback success cannot become full recovery
success without validation; `record_runtime_failure` preserves a terminal
reason; the retained scan rechecks ownership before replay; and the Driver
does not acquire new locks, threads, hot-path allocations or broker calls.
No production caller of the retired threaded-scan wrapper was found in the
repository. The previously established independent reviews apply to the
earlier Deepening task, not this correctness patch.

Independent Spec and Standards reviews for this task were requested repeatedly
through the agent tool. Both reviving existing reviewers and starting new
reviewers were rejected with `PRIME_TRANSFER_IN_PROGRESS` during the interrupted
session's resumption. A subsequent session successfully revived the two existing
non-implementer reviewers for this correctness patch. Both independently
reported PASS, with P0/P1/P2 = 0/0/0 on each axis. Their final reports are
retained in `independent-spec-review.md` and `independent-standards-review.md`
under the run evidence directory. Both independently reconstructed the exact
patch, verified the three source manifests, checked test outcomes and reviewed
the same-scope diagnostic reconciliation. Neither modified executable inputs.

Spec found no actionable defect. A focused stop-after-already-terminal-reason
test is absent; the unchanged `record_runtime_failure` implementation preserves
the existing reason. Standards found no actionable policy breach. The normalized
metadata/range representation and remaining improved TestBody complexity are
advisory design debt, not new diagnoses or required additional scope. Neither
review establishes real broker certification or verifies external C++ callers.

The subsequent session independently rechecked all three 52-path manifests,
reconstructed the exact five-file patch against the frozen baseline without
fuzz, verified the JUnit outcomes, matched all 33 relocated compile database
entries and analyzer command headings, and checked the diagnostic reconciliation.
The Graphify JSON contains the new `ThreadedRecoveryStepResult` and renamed
recovery functions. No executable inputs changed during these checks.

The same existing Debug, ASan/UBSan and selected TSan binaries were executed
again in the subsequent session, without rebuilding. All test names and
outcomes matched the original JUnit files: 213 pass and two skips each for
Debug and ASan/UBSan, and 133 pass for TSan. The integrated source manifest
verified 52/52 before and after. The `resume-*.xml`, `resume-*.log`, exact
TSan selection and `resume-evidence.sha256` retain this repeat-run evidence.

| Acceptance | Status |
| --- | --- |
| A1 Kafka-authoritative recovery boundary | PASS, local driver trace |
| A2 Fail-closed validation and PVC format | PASS, source and local tests |
| B1 Typed callback and immutable completion | PASS, RED/GREEN and tests |
| B2 Legacy retirement and used seams | PASS, source and caller inventory |
| C1 Existing runtime/ownership/publication invariants | PASS, scoped source review and local regression tests |
| C2 Verification and independent review | PASS within the scoped local acceptance: both independent reviews P0/P1/P2 = 0/0/0; local tests, analyzer, formatting and graph gates complete, broker/preset/Hosted CI limitations retained |

## Retro

1. Freeze the task source separately from the integrated test source whenever
   parallel Native changes are present. Both manifests are needed for attribution.
2. Compare diagnostics individually at equal analyzer scope and compiler flags.
   A lower total is insufficient; a changed quantitative message needs an
   explicit one-to-one source/check mapping or remains unmatched.
3. Preserve typed phase boundaries: a command step cannot certify recovery,
   a PVC locator cannot certify broker progress, and a recovery plan grants
   no ownership permission. These invariants prevent rather than merely detect
   the original defects.
4. Do not reuse earlier independent review reports for a subsequent behavioral
   correction. Agent scheduling failure is a review blocker until actual reports
   arrive. The resumed run closed this gate with two new independent reports.
   No new CI job, global skill rule or broad refactoring is proposed.

The existing single master worktree and all unrelated WIP remain in place.
No commit, push, branch, worktree, deployment, canonical infrastructure or CI
change was performed.
