# Certification tool simplification


1. Review duplicate source-string and source-line-count checks as one batch.
2. Move Query evidence evaluation and its tests to Java.
3. Assess how much certification evidence reuse to retain.

## Acceptance criteria

- Apply subtraction before migration.
  Retain a responsibility only when it serves a current requirement or a demonstrated recurring need.
  Remove temporary debugging probes and duplicate checks when their purpose ends.
  Do not translate them solely because they already exist.
- Remove duplicate assertions about implementation names and source size.
  Preserve tests of observable outputs, failure status, process ownership, and credential transport.
  Record necessary checks that still need a behavior-based replacement.
- Preserve the twelve Query verdict checks, their names, their order, and the contract version.
  Preserve the JSON verdict and a nonzero exit status for rejected evidence.
  Missing or malformed evidence must never produce PASS.
- Test Query evaluation through its evidence-directory interface.
  Preserve producer tests for FIX completion correlation and restoration failures.
  Remove the replaced jq evaluator and shell verdict cases.
- Keep deployment orchestration in its current runner.
  Do not add a container dependency to a verifier that only reads JSON files.
- Use directory filters for affected CI workflows.
  Preserve unrelated worktree changes.
- Assess certification phase planning and evidence reuse against current declarations and maintenance responsibilities.
  Do not weaken the existing reuse contract during the Query migration.

## Design

Query evaluation accepts retained evidence and returns a deterministic verdict.
Its tests use the same interface as the runner.
Jackson parses evidence, and JUnit tests successful and rejected scenarios.
These libraries already exist in the project.

A dedicated executable under `tools/query-evidence-verifier` keeps this operational code outside the Query service runtime.
The existing verifier executable owns Risk-to-Matching protocol observations and carries Kafka and gRPC dependencies.
Adding Query file evaluation there would join unrelated operational responsibilities.
The new executable uses the existing Gradle conventions and version catalog.

Source assertions cannot prove that a runner executed an operation or restored a workload.
Tests of generated evidence, command results, and owned-process cleanup provide stronger regression coverage.
Retain a source-order assertion temporarily only when its requirement remains necessary and lacks a behavior test.

## Verification boundary

This change requires local contract tests, the Java verifier suite, and repository Java static analysis.
It does not change deployment manifests, business services, or the certification acceptance rules.
Fixture results do not constitute a new deployed certification result.
