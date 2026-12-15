# Focused GitHub CI: ownership and acceptance

## Scope

GitHub Actions verifies focused changed-code contracts on push and pull
requests; it does not claim complete Local certification.
The authoritative scope decision is
[CI scope](../plans/verification-ci-scope-decision.md). Complete Local
verification uses the required L0–L3 native entry points on clean, committed,
unchanged source under the applicable fixture and cleanup prerequisites of
the [runbook](local-production-like-certification.md).

All selected tests and their native failure propagation remain required.
Do not skip broken tests, add `continue-on-error` to mandatory checks, or
replace real integration behavior with a manifest-only assertion.

## Workflow owners

| Workflow | Required proof |
| --- | --- |
| `ci-java.yml` | Java Verification / Java Quality and Integration: `check verifyOutboxPublicationAndRecovery` in one Gradle invocation: Java quality, Gateway protocol tests, database authority/integrity, Query JDBC and live Outbox CDC |
| `ci-native.yml` | Native Verification / Native Runtime: SHA-verified vcpkg, `ci-messaging` builds the production Matching executable and its Messaging, Lease and telemetry adapters; CTest runs core, adapter, telemetry, startup and liveness tests without external services. Excludes the `kafka-integration` and `approved-local-artifact` labels; clang-tidy and sanitizers remain separate. |
| `ci-kubernetes.yml` | Kubernetes Integration / Risk Command Integration: retained native image build selection contracts, manifest validation through `prepareKubernetesImageInputs` and disposable focused `risk-command` Kubernetes with original CNB images; Gradle/JUnit owns business assertions, safety and exact run-owned cleanup |
| `dependency-submission.yml` | Dependency Graph Submission / Publish Gradle Dependency Graph; `contents: write` belongs only to its publication job |

Push/PR source filters deliberately cover `services/**`, `proto/**`, shared configuration,
new PostgreSQL bootstrap/migration code, CDC connector documents and Native
`tools/native/**` inputs. Native binary and source-download cache keys
include `vcpkg-configuration.json` so registry configuration changes invalidate
the corresponding cache entries. Java and Kubernetes exclude standalone service
documentation while retaining source, configuration and fixture inputs.
The Kubernetes workflow also selects the retained image build contracts through
its existing script and deployment paths.

Java and Kubernetes upload native JUnit evidence even after failure.
The Java invocation shares the dependency, Query and recovery test graph.
The separately registered PostgreSQL live, query-plan and transactional
fencing tasks are not selected by the Hosted Java workflow.
Clang-tidy is Local-only under the
[Native static analysis policy](../reference/native-static-analysis.md).
External actions use commit SHA pins, and standard verification tokens are read-only,
including against job-level permission overrides. Dependency submission has a
read-only workflow token and grants `contents: write` only to the job running
the pinned Gradle dependency-publication action.
The workflows rely on native GitHub checkout and its run/commit metadata.
They do not compare the checkout SHA again or publish a build-input receipt.
Dependency pins and business artifact/session identities remain required.
No CDC step requires an event-history whitespace range. Developers use `git diff --cached --check` for staged changes
(also enforced by the installed existing pre-commit hook) and `git diff --check`
for unstaged changes.

## Hosted capacity and verification boundaries

The runner's standard Docker, disk, memory and load commands emit advisory
diagnostics in an `if: always()` step after the focused run.
The post-run output is visible in the job log and uploaded as a plain text
artifact labeled with GitHub's source SHA, run ID and attempt. Commands that
cannot run on a failed Docker host report their native errors; no sampler,
CSV continuity parser or secondary JSON success verdict is maintained.
The post-run native commands have bounded timeouts, and the filesystem
containing Docker RootDir is measured separately from the workspace.
These host snapshots are **not** time-correlated container memory peaks,
image transfer bytes, Kafka durability, or business success. Separate cgroup/RSS/OOM observations and custom infrastructure identity checks are not acceptance gates. Business fault and durability assertions remain. The actual Gradle `:tools:kubernetes-tests:kubernetesTest -PkubernetesScenario=risk-command` exit status and cleanup
remain the required Hosted gate; the advisory diagnostics never override it.

## Verification authority

The GitHub workflow files and actual hosted job outcomes are the authorities
for effective triggers, permissions, selected tests and completion. Local
Gradle plugin application and real project tasks verify build conventions;
the image build shell contract exercises inventory and selection; neither these
tests nor a local YAML check can prove remote Hosted dispatch.
Keep assertions and cleanup in the owning domain/integration tests, without
a second workflow-verdict parser.

This document describes the currently configured scope, not evidence that
every hosted workflow has passed at a particular source revision. A passing
focused job never supersedes complete Local acceptance evidence.
