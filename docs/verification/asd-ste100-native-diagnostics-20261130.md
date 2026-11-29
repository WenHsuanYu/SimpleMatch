# Native Matching diagnostic precision (2026-11-30)

This change isolates the previously reviewed Native Matching Engine ASD-STE100 diagnostic corrections from a shared, dirty `master` worktree. It contains six diagnostic-literal or formatting-only adjustments in four production files and a public-seam PVC metadata regression test. The original WIP also includes other Native diagnostic changes and functional Kafka fixture changes, which are not part of this commit.

## Behavior and compatibility

- Report invalid PVC baseline metadata without incorrectly calling syntactically valid but incomplete JSON malformed. `PvcBaselineMetadataStore::load()` continues to reject missing required fields, preserve the `nlohmann::json` detail, and fail closed.
- Preserve the existing committed-offset query diagnostic prefix `unable to query Matching Kafka committed offset:` because `RdkafkaCppApiBrokerTest.RejectsPendingTransactionalOffsetAndRecoversFromCommittedNext` asserts it. The isolated commit changes its formatting but not the resulting error text.
- Keep Lease, runtime observation, PVC schema/offset, and coordinator-capacity diagnostics aligned with their existing validation predicates. No change to exception types, Kafka offsets, ACK-before-commit, Matching Core, Lease self-fencing, SPSC Rings, or deterministic replay.

## Verification

The public `PvcBaselineMetadataStore::load()` regression `PartitionReplayCoordinatorTest.ReportsMissingMetadataFieldWithoutCallingValidJsonMalformed` demonstrated a real RED failure followed by GREEN. The final Local full Native CTest result was 233 PASS, 2 broker-fixture SKIPPED, 0 failure. The ASan/UBSan CTest result was 204/204 PASS. Five production clang-tidy translation units reported 596 existing diagnostic emissions before and after; source-message/check identities had zero newly introduced diagnostics. The new test translation unit had no new diagnostics. Focused Google clang-format and `git diff --check` passed. Independent Standards and Spec reviews reported P0/P1/P2 = 0/0/0 within this scope.

The supporting source hashes, actual commands, RED/GREEN logs, analyzer comparison, review reports, and ticket retro are stored in the run-owned local evidence at `out/verification/asd-ste100-native-diagnostics-20261130/` (ignored by Git).

## Deliberate limitations

The two Kafka broker fixture tests require an isolated disposable broker and were skipped in this run; their runtime correctness has not been certified. External systems might match full human-readable exception messages, and their parser/alert inventory is not verified. A future migration of a diagnostic prefix requires a separately tested compatibility plan. The Local verification is not a clean-tree `verifyAll` or a canonical deployment certification.
