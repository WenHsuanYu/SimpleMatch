# Java code quality rule catalog

This catalog links observed SimpleMatch Java defects to design changes, regression evidence, and
decisions about mechanical enforcement. The canonical PMD configuration is
`config/pmd/simplematch-design.xml`. Any PMD rule/property/threshold/priority/exclusion change
requires per-change human approval under `AGENTS.md`; this catalog does **not** authorize a gate.

## Enforcement model

`./gradlew -q staticAnalysis` compiles Java 25 production and test source with Error Prone, and
runs the configured PMD, Checkstyle, and SpotBugs analyses on handwritten production source.
The Gradle conventions live in `SimpleMatchJavaConventionsPlugin.kt` and
`SimpleMatchJavaQualityPlugin.kt`; Java CI calls `staticAnalysis` in `.github/workflows/ci-java.yml`.
Error Prone currently makes `MissingOverride`, `EqualsGetClass`, and
`FutureReturnValueIgnored` errors. Checkstyle is configured with `maxWarnings = 0`.
The PMD `CyclomaticComplexity` rule is already blocking. There is no established ast-grep Java
CI gate in the inspected Gradle conventions and Java workflow; do not assume its presence.

| Smell ID | Observed defect or limitation | Design owner / remedy | Enforcement decision |
|---|---|---|---|
| `JQ-RISK-001` | Untrusted Account gRPC description entered `AdmissionFailure.Detail` and public rejection | `GrpcAccountReservationClient.translate` uses a fixed, client-safe detail | Behavioral contract tests **blocking when run**; custom static rule **deferred** |
| `JQ-RISK-002` | Rejection tests asserted only `hasRejected` | `OrderAdmissionGrpcServiceFailureMappingTest` verifies identity, instrument, reason and metadata | Boundary contract test; structural lint **not justified** |
| `JQ-RISK-003` | Repeated RPC-specific gRPC status switches could drift | `AdmissionGrpcFailureMapper` centralizes mapping for submission, cancel and lookup | Parameterized cross-entry-point test; generic static lint **not justified** |
| `JQ-RISK-004` | Failure mapper had excessive cyclomatic complexity before helper extraction | Extracted `backpressureStatus` while preserving mappings | **Existing blocking PMD `CyclomaticComplexity`**, no new rule |

## JQ-RISK-001 — Upstream error text at a public business-rejection boundary

**Root cause and invariant.** An internal RPC status description is not an externally approved
business reason. Previously, `GrpcAccountReservationClient.accountDescription` concatenated
`Status.fromThrowable(failure).getDescription()` into `AdmissionFailure.invalidCommand`, which
`OrderAdmissionGrpcService.rejection` serialized to a v2 protobuf response. Gateway can forward
that rejection detail to FIX. A remote `INVALID_ARGUMENT` must remain a business validation
rejection with `INVALID_COMMAND`, but must not forward arbitrary upstream status descriptions.

Before (real source shape, now removed):

```java
final String description = Status.fromThrowable(failure).getDescription();
return description == null || description.isBlank()
    ? "account reservation command was invalid"
    : "account reservation command was invalid: " + description;
```

After: `translate` returns `AdmissionFailure.invalidCommand` with the constant
`"account reservation command was invalid"`; original Account status still determines the
exception type. The production adapter continues to distinguish conflict, invariant violation,
temporary unavailability, and unexpected upstream failure.

**Negative behavioral fixture:** a real local Account gRPC server responds with
`Status.INVALID_ARGUMENT.withDescription("private account schema=customer_secrets, key=restricted")`.
**Positive behavioral fixture:** the same RPC produces `AdmissionValidationException`, reason
`INVALID_COMMAND`, detail `"account reservation command was invalid"`, and its public exception
message contains no remote detail. The executable fixture is
`GrpcAccountReservationClientErrorMappingTest.mapsInvalidArgumentToValidation`; it was observed
RED before the fix and GREEN afterward in the 2026-11-30 Local run described below. This test
verifies the real Account-to-Risk transport
boundary, not a deployed Gateway FIX session.

**Static-rule candidate, not enabled:** a Java AST matcher can locate a direct
`AdmissionFailure.invalidCommand(Status.fromThrowable(x).getDescription())` call. However, the
*actual* defect used an intermediate helper and string concatenation. An AST-only rule misses
that negative fixture and other aliases, flows through DTOs, and calls across methods. A blanket
ban on `getDescription` would incorrectly reject legitimate internal diagnostics. Reliable
enforcement would require explicit trust-level/taint tracking across the RPC/domain/protobuf
boundary or a much narrower verified API contract. The former entails substantial maintenance
and false-positive risk across multiple services; the latter is currently owned by regression
tests. **No blocking custom ast-grep, PMD, Error Prone, Checkstyle, or SpotBugs rule was added.**

Candidate rule identity: `JQ-RISK-001-TAINT` (proposal only). Source: untrusted
`io.grpc.Status.getDescription()` returned by an upstream RPC. Sink: externally serialized
`AdmissionFailure.Detail` or protobuf `reasonDetail`, including intermediate local variables,
methods, and DTOs. Allowed path: explicit client-safe constant/allowlisted mapping.
Intended scope: handwritten Java service-boundary adapters. Proposed diagnostic:
`Untrusted upstream RPC description can reach a public business-rejection detail.`
Checkstyle checks source structure and SpotBugs analyzes bytecode; neither establishes this
cross-method trust boundary from a local pattern. A custom Error Prone checker could inspect
typed Java calls but would need explicit whole-flow taint and sanitizer models. Java ast-grep can
flag direct calls but cannot prove propagation or account for aliases. The incident's actual
negative fixture would evade a direct-call pattern. False negatives include helpers, aliases,
and inter-service protobuf flows; false positives include internal-only diagnostics and vetted
safe constants. Compiler/CI costs include Java 25 compatibility, custom rule maintenance,
whole-repository audits, and executable positive/negative fixtures at tool upgrades. Without
those investments, **this proposed rule has no enforced diagnostic or nonzero CI gate**.

Scoped inventory: the inspected Risk production source had one identified direct Account
transport-description leak before this change. A search of `services/risk-service/src/main/java`
for `getDescription()`, `Status.fromThrowable`, and `AdmissionFailure` factory calls found no
second matching transport-description-to-validation path after the fix. This is **not** a
whole-repository taint-flow certification. A successful Account RPC returning an explicit
business rejection with `reasonDetail` has a distinct policy and needs separate validation.

## JQ-RISK-002 — Incomplete public rejection assertions

**Before:** `invalidSubmissionsKeepTheirProtobufBusinessRejection` checked only observer
completion, null error, and `hasRejected()`. A missing command ID, order ID, account ID,
instrument, enum reason, reason detail, or event metadata could pass unnoticed.
**After:** the same test supplies nonempty New Order and Cancel identities and instrument and
asserts all these fields, a fixed clock timestamp, `v2` schema, source service, event ID,
correlation ID, and absence of false acceptance. Negative fixture (coverage gap): an otherwise
unchanged rejection with `orderId` removed would pass the prior test. Positive fixture:
`OrderAdmissionGrpcServiceFailureMappingTest.invalidSubmissionsKeepTheirProtobufBusinessRejection`
asserts the complete response and passes with existing production serialization unchanged.

Compiler, Error Prone, Checkstyle, PMD, and SpotBugs cannot infer from syntax alone which
external protobuf contract fields each individual test must assert. Requiring every test to call
every getter would produce false positives on intentionally narrow tests, and reflection/matcher
helpers would produce false negatives. Keep this as a test-review checklist item and executable
contract test, not an imprecise static blocking rule.
A structural rule such as `require getReasonDetail() in every test` has no sound fixture split:
a narrow status-only test is valid, whereas a weak assertion may mention the getter. The
existing JUnit contract test already runs under Gradle/CI without adding a new analyzer.

## JQ-RISK-003 — Duplicated RPC failure classification

Previously each RPC entry point could independently drift in mapping conflict, unavailable,
backpressure and unexpected errors. The package-private `AdmissionGrpcFailureMapper` now owns
the status policy; it does not own protobuf business rejections. Negative scenario:
submission returns `RESOURCE_EXHAUSTED` for a backlog while cancellation returns `INTERNAL` for
the same exception. Positive executable fixture: parameterized
`OrderAdmissionGrpcServiceFailureMappingTest.submissionAndReconciliationUseTheSameSafeErrorStatus`
tests the same error matrix across three RPCs. Gateway retries are independently verified by
`ResilientRiskSubmissionClientTest`: `UNAVAILABLE`/`DEADLINE_EXCEEDED`/`RESOURCE_EXHAUSTED`
retry; `ALREADY_EXISTS`/`INTERNAL` do not. These are caller and transport semantics, not a local
AST shape. A naive rule banning `catch` clauses or switches would create false positives on
valid exception translation and fail to detect inconsistency across methods. No new lint gate.
One shared mapper is present for these three RPC entry points. Equivalent duplicates elsewhere
in the repository have **not** been counted; no whole-repository coverage is claimed.

## JQ-RISK-004 — Mapper branch complexity

The earlier candidate-2 implementation was reported to exceed the existing PMD
`CyclomaticComplexity` threshold before helper extraction. That historical failure was not
rerun for this catalog. Extracting `backpressureStatus(Reason)` reduced complexity without changing
the status matrix. The negative fixture is the original single-method branch structure;
the positive source is the current `AdmissionGrpcFailureMapper` and its cross-entry-point tests.
The canonical PMD rule in `config/pmd/simplematch-design.xml` is the machine-checkable gate;
its parser is able to recognize branching including Java switch syntax. Current source must
still pass a fresh `staticAnalysis` before delivery. No changes to rule settings, scope or CI.

## Local verification record — 2026-11-30

The observed baseline HEAD was `280889ce` on `master`; source and test files were dirty, and
other WIP was present. This is a test-run identification, **not** a clean-tree certification or
claim that HEAD alone reproduces the uncommitted source. The negative test was executed after
changing only the test expectation but before applying the Account adapter fix:

| Step | Command / evidence | Result |
|---|---|---|
| RED | `./gradlew :services:risk-service:test --tests 'com.simplematch.riskservice.admission.GrpcAccountReservationClientErrorMappingTest.mapsInvalidArgumentToValidation' --console=plain` | 1 test, 1 expected failure at `GrpcAccountReservationClientErrorMappingTest.java:66` |
| Protobuf baseline coverage | Same Risk test task, filtering `OrderAdmissionGrpcServiceFailureMappingTest.invalidSubmissionsKeepTheirProtobufBusinessRejection` | 1 test PASS without a serializer change |
| Account + Risk status GREEN | Risk test task filtering `GrpcAccountReservationClientErrorMappingTest` and `OrderAdmissionGrpcServiceFailureMappingTest` | Gradle exit 0 after adapter fix |
| Gateway retry + FIX responder | Gateway test task filtering `ResilientRiskSubmissionClientTest` and `RiskSubmissionResponderTest` | Gradle exit 0; 2 XML suites / 9 tests, 0 failures |
| Full Risk regression | `./gradlew :services:risk-service:test --console=plain` | Gradle exit 0; 35 XML suites / 212 tests, 0 failures |
| Static quality | `./gradlew -q staticAnalysis --console=plain` | Gradle exit 0 both before and after removal of the raw DEBUG throwable argument |

After the independent Standards review identified untrusted exception logging in the first
fix, `GrpcAccountReservationClient` was adjusted to log only a fixed `INVALID_ARGUMENT` status
message. The full Risk suite was then rerun successfully (Gradle exit 0), followed by
`staticAnalysis` (Gradle exit 0). This closes the review's conditional log-exposure finding
without introducing a new logger suppression or forwarding upstream exception text.

JUnit XML evidence is generated under `services/risk-service/build/test-results/test/` and
`services/quickfix-gateway/build/test-results/test/`; these are mutable build outputs in a
shared worktree, not durable immutable artifacts. The RED test outcome is supported by the
observed Gradle failure, not by a retained failing XML after the GREEN rerun. CI runs
`staticAnalysis` as configured in `.github/workflows/ci-java.yml`; the listed local commands
do not independently prove a hosted CI execution. No canonical PMD policy edit was authorized.

## Review-only follow-ups and promotion criteria

Reviewers must verify that public error text has an explicitly documented audience, that a
business-rejection payload is not automatically considered safe merely because gRPC status
descriptions are fixed, and that transport retryability remains distinct from business rejection.
Separately evaluate whether nonretryable Gateway errors should increment the circuit breaker;
existing behavior was not changed in this slice.

**Separate correctness concern requiring follow-up:** `OrderAdmissionApplicationService.admit`
persists `PENDING` before calling Account. An Account `INVALID_ARGUMENT` is then rethrown as
validation and serialized by the Risk gRPC adapter as a terminal-looking business rejection,
without necessarily finalizing the Risk journal. Gateway may record `REJECTED` in its durable
recovery sidecar while Risk remains `PENDING`. This is a conditional cross-service recovery
consistency risk, not fixed by safe-text mapping. It requires a separately specified lifecycle
and reconciliation change plus end-to-end tests; do not treat the present regression suite as
certifying it. The full Account→Risk→Gateway FIX round trip was not executed in this slice.

Any future static-rule proposal must name its AST/typed/data-flow predicate, scope, diagnostic,
owner, Java 25 syntax support (records, sealed types, patterns, generics, annotations), and
negative and positive executable fixtures. Measure whole-repository violations and false
positives/negatives, show Gradle/CI nonzero exit on the negative fixture and success on the
positive fixture, and document versioning and maintenance cost. Keep a rule report-only until
those checks pass and its responsible developer explicitly authorizes any PMD policy change.
No new blocking rule, suppressions, threshold increases, or parallel PMD ruleset are introduced
by this catalog.
