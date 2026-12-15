# Focused CI scope and verification policy

## Current decision

GitHub Actions runs **focused, requirement-owning checks** on selected push
and pull-request changes. Hosted workflows do not execute the repository's
complete Local deployment acceptance and do not certify Staging or Production.
Complete Local acceptance remains bound to the
[Local runbook](../verification/local-production-like-certification.md).
Changes to shared infrastructure must select all affected verification owners;
separating jobs never permits dropping failure, cleanup or business assertions.
Local LLVM 21.1.8 analysis remains separate from CI,
Gradle and CTest. Native Verification uses `ci-messaging` to build the
production Matching runtime and run its existing tests that do not require
a real Kafka Broker, Kubernetes Lease fixture or approved Local artifact.
Full Native acceptance retains all those integration witnesses under
`full-native-dev`. The smaller `ci-fast` core preset remains available.

The actual workflow YAML and Gradle task graph own exact triggers, timeouts,
test lists and failure propagation. The current mapping is maintained in
[Focused CI](../verification/focused-ci-contract.md). Do not introduce
`continue-on-error`, skip mandatory tests, substitute metadata for behavioral
coverage or retry a deterministic failure solely to obtain a PASS.

## Local commit hygiene

Developers and agents run `git diff --cached --check` on staged changes
before committing and `git diff --check` on unstaged changes. The installed
pre-commit hook enforces its own staged checks; it is not a substitute for
reviewing the intended patch. GitHub's checkout metadata identifies the hosted source; no separate SHA
comparison is required.
No whole-Git-history whitespace scan is required for focused hosted CI.

## Dependency and execution identity

| Input | Current authority |
| --- | --- |
| Source revision | Git object ID and the effective GitHub checkout/run identity; PR merge checkouts are identified as such |
| External Actions | Reviewed upstream commit SHA with a release reference; update proposal requires maintainer review |
| Native toolchain | Verified vcpkg checkout, manifest/config/triplets and matching cache inputs |
| Downloaded tools | Trusted checksum and applicable source/version review |
| Container image | Actual Matching session image ID or platform-specific registry manifest digest; native build dependencies |
| Java libraries | Gradle catalog/BOM and dependency locks, updated with the owning tests |

External Actions must remain pinned and ordinary verification tokens
least-privileged. Dependency graph publication may have its narrowly scoped
`contents: write` grant, not a workflow-wide write permission. Native
dependency updates must preserve the tested versions and checksum/provenance
controls. Pinning an input alone does not prove a reproducible runtime.

## Acceptance and follow-up

Hosted source selection and required-check behavior must be confirmed by
actual GitHub job execution; local syntax and task-graph checks are not
equivalent. Infrastructure changes must preserve bounded execution, failure
diagnostics, security and exact run-owned cleanup. Remaining cross-service
deployment requirements belong to their current Issues and
[Local runbook](../verification/local-production-like-certification.md),
not to a historical hosted-runner capacity estimate.
