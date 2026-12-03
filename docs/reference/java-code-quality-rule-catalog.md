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
The pinned ast-grep 0.45.0 source-contract scan is **local-only**, invoked explicitly
through `./gradlew sourceLint`. It uses `config/ast-grep/sgconfig.yml` with rule
fixtures under `config/ast-grep/tests/`; it is not selected by hosted Java CI,
`staticAnalysis` or `verifyAll`. Java CI does not select Matching C++ changes as
Java-specific inputs. This is distinct from the PMD/Checkstyle
quality policy and does not attempt generic dataflow or type inference. It bans the
deprecated Kafka `MockConsumer(OffsetResetStrategy)` constructor forms (including
common raw, fully qualified and mixed-qualification syntax), the Testcontainers 2 legacy PostgreSQLContainer
import/constructor and legacy-package wildcard import, and Jackson 3 `asText()` and
`asText(defaultValue)`
only where a matching `tools.jackson.databind` import is present. Jackson 2-only `com.fasterxml` calls are not
deprecated under this contract; mixed Jackson 2/3 imports in one source file can
produce false positives because ast-grep does not resolve the receiver type.
The Kafka consumer anti-pattern rules also reject literal `enable.auto.commit=true`
in the selected Java map/property calls and Native librdkafka configuration calls.
This protects explicit ACK ordering; it is not a proof of effective runtime config,
arbitrary indirection, all deprecated APIs, or transaction/ACK ordering. The explicit
local source lint check requires **ast-grep 0.45.0 and Python 3** (standard library only);
Gradle runs the Python diagnostic-precision verifier as part of `sourceLintFixtures`,
not through an ast-grep plugin. Install the pinned tool once, then run:

```sh
cargo install --locked ast-grep --version 0.45.0
./gradlew sourceLint
```

The `java-no-package-qualified-type`, `java-no-package-qualified-annotation`,
`java-no-package-qualified-static-type-access`, and
`java-no-single-package-qualified-static-field` rules require imported, short type names in all
handwritten `.java` files (production, test, and test fixtures). They cover type declarations,
generic arguments, constructors, casts, `instanceof`, class literals, marker and valued
annotations, static fields/methods, and method references. Java package and import declarations
remain valid, as do qualified **nested type** names beginning with an uppercase class name,
such as `Map.Entry` or `Thread.State`. Java module directives (`uses` and `provides`) are
excluded deliberately; their qualified names belong to module declarations, outside ordinary
Java code. Code comments, Javadocs, and strings such as reflection/configuration class names
are not AST type references and are left alone. Generated Java under ignored build directories
is not scanned.

The additional `java-no-package-qualified-record-pattern` rule covers qualified Java record
deconstruction in `switch` labels. The pinned ast-grep Java parser reads these qualified
patterns as method invocations, so the rule is scoped to switch labels and uppercase record
names; `instanceof` record patterns are already covered by the qualified-type rule.
The local `sourceLintFixtures` task also runs `sourceLintPrecisionFixtures`, which checks
the exact rule IDs, match counts, and byte offsets for generic type arguments, explicitly
parameterized method/constructor references, and record deconstruction. The precision cases
are in `config/ast-grep/tests/java-fqn-precise-matches.json`. These tests use
`scripts/verify-ast-grep-java-fqn.py` to invoke ast-grep and compare its complete JSON
diagnostics; ast-grep does not execute the Python script itself.

**Precision boundary:** Java's parser does not resolve a dotted expression to a package, type,
or instance field. The expression rule consequently requires at least two lowercase package
segments, or a single lowercase package followed by a mixed-case type and selected static
members. It may miss single-segment package references with acronym/single-letter type names
(`p.URL` or `p.T` in an expression) or lowercase static fields (`p.Type.value`), or flag
unconventional instance-member chains that resemble package
and class names. The type and annotation rules use a lowercase leading segment, consistent
with Java package naming conventions. Packages that begin with uppercase characters are outside
this syntactic rule. Where two API types have the same simple name and Java cannot import both,
resolve that naming collision explicitly in source/design review; there is no implicit linter
exemption for in-code FQNs. No AST-only rule can guarantee semantic identification of every
fully qualified expression.

**Rollout observation (2026-12-03, live dirty worktree):** the full scan reported 659
FQN diagnostics across 231 Java files (248 type references, 6 annotation names, 405 static
access expressions). These existing usages require source remediation before the blocking
`sourceLint` can pass; this no longer blocks the independent `staticAnalysis` or
`verifyAll` tasks. The count is a point-in-time baseline, not a persistent suppression
list or evidence that the source has already been migrated. The rules have
`severity: error`, and the explicit `ast-grep scan --error` returns code 1
when diagnostics remain; Gradle propagates that code as a failed `sourceLint`
task. Removing `--error` alone would not resolve error-level findings.
Some source locations have
conflicting type names (for example Kafka and JDK `TimeoutException`); Java has no
import aliases, so those sites need deliberate source/design resolution rather than
a blind import replacement. Do not disable `--error` or silently exempt existing sources.

Error Prone currently makes `MissingOverride`, `EqualsGetClass`, and
`FutureReturnValueIgnored` errors. Checkstyle is configured with `maxWarnings = 0`.
The PMD `CyclomaticComplexity` rule is already blocking. The ast-grep scan detects only
the specified syntactic forms; semantic contracts still require behavioral tests.

| Smell ID | Observed defect or limitation | Design owner / remedy | Enforcement decision |
|---|---|---|---|
| `JQ-RISK-001` | Untrusted Account gRPC description entered `AdmissionFailure.Detail` and public rejection | `GrpcAccountReservationClient.translate` uses a fixed, client-safe detail | Behavioral contract tests **blocking when run**; custom static rule **deferred** |
| `JQ-RISK-002` | Rejection tests asserted only `hasRejected` | `OrderAdmissionGrpcServiceFailureMappingTest` verifies identity, instrument, reason and metadata | Boundary contract test; structural lint **not justified** |
| `JQ-RISK-003` | Repeated RPC-specific gRPC status switches could drift | `AdmissionGrpcFailureMapper` centralizes mapping for submission, cancel and lookup | Parameterized cross-entry-point test; generic static lint **not justified** |
| `JQ-RISK-004` | Failure mapper had excessive cyclomatic complexity before helper extraction | Extracted `backpressureStatus` while preserving mappings | **Existing blocking PMD `CyclomaticComplexity`**, no new rule |
| `JQ-RISK-005` | A post-journal Account validation was emitted as a terminal rejection while Risk remained `PENDING` | Account adapter returns a rejected domain outcome, followed by the existing atomic Risk finalizer | Real Account gRPC + PostgreSQL + Risk gRPC contract tests; no sound local AST rule |
| `JQ-RISK-006` | Fail-closed wrapping discarded all underlying failure categories | Preserve a safe underlying exception type, never a message or raw cause chain | Privacy-aware behavioral test; static taint rule deferred |
| `JQ-ACCOUNT-001` | One RPC `try` mapped post-persistence observer failures to request `INVALID_ARGUMENT` | Separate request validation, business operation and observer delivery phases | Account gRPC contract tests; generic static gate deferred |
| `JQ-RISK-007` | CAS tests covered equal accepted outcomes, not competing accepted/rejected decisions | Exercise both ordered winners on the real PostgreSQL seam | Concurrency contract test; no sound local static predicate |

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

After the first error-text fix (commit `47a7afeb`), `translate` constructed a fixed-detail
`AdmissionValidationException`. The subsequent `JQ-RISK-005` correction keeps that safe text and
reason code, but returns `ReservationOutcome.rejected` at the Account transport adapter. This
ensures the durable journal is finalized before Risk issues the same public business rejection.
The adapter still distinguishes conflicts, invariants, temporary outages and unexpected errors.

**Negative behavioral fixture:** a real local Account gRPC server responds with
`Status.INVALID_ARGUMENT.withDescription("private account schema=customer_secrets, key=restricted")`.
**Positive behavioral fixture:** the same RPC now produces `ReservationOutcome.rejected` with
reason `INVALID_COMMAND` and detail `"account reservation command was invalid"`; no raw remote
description escapes. The current fixture is
`GrpcAccountReservationClientErrorMappingTest.mapsInvalidArgumentToRejectedReservationOutcome`.
The earlier `mapsInvalidArgumentToValidation` test was observed RED→GREEN for the initial
safe-text-only fix before commit `47a7afeb`. The current fixture extends this boundary contract
to terminal decision semantics; neither fixture alone certifies deployed Gateway FIX behavior.

**Static-rule candidate, not enabled:** a Java AST matcher can locate a direct
`AdmissionFailure.invalidCommand(Status.fromThrowable(x).getDescription())` call. However, the
*actual* defect used an intermediate helper and string concatenation. An AST-only rule misses
that negative fixture and other aliases, flows through DTOs, and calls across methods. A blanket
ban on `getDescription` would incorrectly reject legitimate internal diagnostics. Reliable
enforcement would require explicit trust-level/taint tracking across the RPC/domain/protobuf
boundary or a much narrower verified API contract. The former entails substantial maintenance
and false-positive risk across multiple services; the latter is currently owned by regression
tests. **No custom taint or privacy-flow rule was added.** The separate deprecated-API ast-grep gate above does not claim to enforce this boundary.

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

**Risk-side consistency correction:** `JQ-RISK-005`, documented below, addresses the identified
post-journal Account `INVALID_ARGUMENT` path. It does not claim complete deployed
Account→Risk→Gateway FIX or failure-recovery certification.

## JQ-RISK-005 — A terminal reply without a durable terminal decision

**Root cause:** `OrderAdmissionApplicationService.admit` journals `PENDING` before calling
Account, and formerly rethrew Account's `AdmissionValidationException`. The Risk gRPC adapter
then created a protobuf business `REJECTED` without finalizing the authoritative Risk journal;
Gateway could persist a terminal sidecar `REJECTED` while Risk remained `PENDING` and scheduled
recovery continued to retry. This violates the durable authority and replay invariant in
`docs/adr/0004-risk-admission-aggregate-root.md`.

**Before:** Account gRPC `INVALID_ARGUMENT` → `AdmissionValidationException` → unjournaled Risk
protobuf rejection. **After:** the Account adapter returns a fixed, sanitized
`ReservationOutcome.rejected("INVALID_COMMAND", "account reservation command was invalid")`.
Synchronous admission and pending recovery both call the existing
`AdmissionLifecycleTransactions.finalizeAdmission`, which owns the local terminal CAS and keeps
rejected admissions out of the Matching outbox. Pre-journal command validation still uses the
existing protobuf business rejection. If an Account port unexpectedly throws validation after
`PENDING`, `OrderAdmissionApplicationService` instead emits an internal dependency failure,
not a terminal client rejection. If finalization fails, Risk returns a transport error and
the journal stays `PENDING` for recovery. The Risk gRPC response adapter retains the original
submitted instrument when serializing a durable rejected `AdmissionResult`.

**Negative executable fixtures:** a local Account gRPC server returns `INVALID_ARGUMENT` with
an internal detail. The initial RED of
`OrderAdmissionApplicationServiceTransactionTest.accountInvalidArgumentFinalizesBeforeTerminalReply`
called the application directly and observed `AdmissionValidationException` after committing
`PENDING`. That test was then expanded to invoke the Risk gRPC entry point; under the previous
production implementation it would receive a protobuf rejection while the journal remained
`PENDING`. The recorded RED therefore applies to the initial direct-application revision, not
to the current expanded test body.
The initial RED command was
`./gradlew :services:risk-service:test --tests 'com.simplematch.riskservice.admission.OrderAdmissionApplicationServiceTransactionTest.accountInvalidArgumentFinalizesBeforeTerminalReply' --console=plain`;
it reported one failing test with `AdmissionValidationException` and Gradle exit 1. The mutable
test body and output were subsequently replaced. **The expanded Risk gRPC version was not
separately observed RED against the old implementation.** Do not count the two versions as
two RED executions.
`GrpcAccountReservationClientErrorMappingTest.mapsInvalidArgumentToRejectedReservationOutcome`
also failed before adapter normalization. A durable rejected `AdmissionResult` lost its instrument
in `OrderAdmissionGrpcServiceFailureMappingTest.durableRejectedSubmissionsKeepTheirProtobufContract`
before the protobuf adapter correction. A deliberately nonconforming Account port throwing
validation after journaling was confirmed RED in
`OrderAdmissionApplicationServiceTransactionTest.unexpectedAccountValidationKeepsPendingForReconciliation`.

**Positive fixtures:** the same real local Account gRPC, PostgreSQL journal and Risk gRPC paths
now assert durable `REJECTED`, reason/code and request identity, fixed metadata and instrument,
reconciliation `REJECTED`, no Matching outbox, and one Account call across command replay.
`pendingAccountInvalidArgumentRecoveryFinalizesOnce` covers aged `PENDING` recovery.
`accountRejectionFinalizationFailureRemainsPendingForRecovery` covers failed terminal writes
followed by recovery. A separate Gateway responder test protects terminal FIX and sidecar
semantics; a combined deployed Gateway FIX session was **not** run for this change.

**Rule decision:** semantic ordering and transaction durability span gRPC, domain outcomes,
PostgreSQL and Gateway WAL. A Java AST pattern may catch a direct throw but cannot determine
whether `PENDING` was committed, whether a terminal CAS succeeded, or what the remote outcome
means; it would miss aliases and indirect paths and flag valid pre-journal validation.
Error Prone typed-checker work would require explicit flow/transaction models, with high
false-positive and upgrade costs. The measured Java service tests and existing static analysis
are the current enforcement owners. **No new static blocking rule or PMD policy change.**

### Local P1 verification — 2026-11-30

Risk `PENDING` → Gateway terminal `REJECTED` was found on a shared `master` worktree immediately
after commit `47a7afeb`. The new P1 code remains uncommitted; intervening commits from other
actors can advance HEAD. The focused Account adapter test and PostgreSQL admission test each
demonstrated RED for the missing terminal transition. The durable protobuf test demonstrated RED
for the dropped instrument. The nonconforming Account port test demonstrated RED for wrongly
propagated validation. After targeted fixes, these paths reached GREEN.

| Verification | Observed outcome |
|---|---|
| Real local Account gRPC + Risk PostgreSQL + direct Risk gRPC service invocation, reconciliation, replay | PASS; Risk `REJECTED`, version 1, safe reason, matching instrument, no Matching outbox, one Account call |
| Pending recovery from aged journal and terminal-write failure | PASS; retry persists `REJECTED` once, leaves no rejected Matching event |
| `./gradlew :services:risk-service:test --console=plain --max-workers=1` | 35 XML suites, 216/216 tests PASS, zero failures/errors/skips |
| `./gradlew :services:quickfix-gateway:test --console=plain --max-workers=1` | 49 XML suites, 272/272 tests PASS, zero failures/errors/skips |
| First `./gradlew -q staticAnalysis --console=plain --max-workers=1` | FAILED: existing PMD `CyclomaticComplexity` counted 11 in `GrpcAccountReservationClient.translate` |
| After extracting `transportFailure`, same `staticAnalysis` task | PASS, exit 0; unchanged canonical PMD policy |

The local Risk/Gateway tests and static gate do not independently certify a deployed
Account→Risk→Gateway FIX end-to-end session, every crash boundary, or hosted CI. JUnit XML in the
shared build trees is mutable and is not a durable immutable run artifact. A separate Gradle
binary-results race during a focused run was not classified as either a production defect or a
test PASS; later complete suite runs succeeded without deleting shared build outputs.

Any future static-rule proposal must name its AST/typed/data-flow predicate, scope, diagnostic,
owner, Java 25 syntax support (records, sealed types, patterns, generics, annotations), and
negative and positive executable fixtures. Measure whole-repository violations and false
positives/negatives, show Gradle/CI nonzero exit on the negative fixture and success on the
positive fixture, and document versioning and maintenance cost. Keep a rule report-only until
those checks pass and its responsible developer explicitly authorizes any PMD policy change.
No new blocking rule, suppressions, threshold increases, or parallel PMD ruleset are introduced
by this catalog.

## Incremental smell-to-rule evaluations — 2026-11-30

These entries describe executable **behavioral contracts**, not new static-analysis gates.
Checking that a catch block exists cannot prove that a remote transaction has committed, a
journal was finalized, or sensitive data cannot flow through an exception chain. Each candidate
below identifies the negative/positive fixture, rule predicate, false results and promotion cost.

### JQ-RISK-006 — Privacy-safe diagnosis of an unexpected Account exception

**Root cause / principle:** Lost diagnostic context. Previously,
`OrderAdmissionApplicationService.admit` converted a port-thrown `AdmissionValidationException`
after `PENDING` into a cause-less synthetic `IllegalStateException`. This correctly prevented a
false business `REJECTED`, but hid the underlying failure category. Passing the raw cause would
violate the upstream privacy boundary: `OrderAdmissionGrpcService` logs unexpected throwable
chains with the command identity.

**Real before:** `new IllegalStateException("Account returned validation after pending journal commit")`.
**After:** the synthetic diagnostic adds only the simple Java class name of the original
underlying cause, or `none` if absent. This is **not a fixed allowlist or bounded taxonomy**;
the class names originate from locally loaded Java types, not upstream exception messages.
It never attaches that cause, its message, unvalidated upstream reason codes, or raw stack trace.
The external gRPC status stays fixed `INTERNAL`, the Risk journal stays `PENDING`, and no Matching
outbox record is inserted. It supplies a message-free operator type hint, not a complete
root-cause traceback.

**Rule candidate:** `CANDIDATE-RISK-PRIVACY-SAFE-CAUSE`; owner: Risk admission-to-gRPC seam;
status: **deferred, non-blocking**. Required predicate: after a durable `PENDING` is written,
an untrusted Account exception must not reach a protobuf reason, transport description or
throwable logger, while a reviewed message-free exception classification may be retained. Proposed
diagnostic: `Untrusted Account exception details can escape through internal failure logging;
replace them with a safe diagnostic category.` A custom Error Prone taint checker would need
typed origin-to-sink and interprocedural exception-flow models. Checkstyle, PMD, SpotBugs and
plain ast-grep cannot establish this semantic property reliably.

**Negative fixture:** the pre-fix application conversion discards all cause identity; another
unsafe implementation that attaches the raw exception exposes private Account values through
the stack trace. **Positive fixture:**
`OrderAdmissionApplicationServiceTransactionTest.unexpectedAccountValidationKeepsPendingForReconciliation`
injects both a private validation message and a private nested exception, then asserts a safe
type, no private text or raw nested cause, and durable `PENDING` with empty Matching outbox.
The actual missing-type test was observed RED before this change and GREEN afterward.

**Inventory / accuracy:** one identified production conversion site in the Risk application,
now corrected (1→0); no repository-wide taint proof. Blanket bans on `getCause()` or logging
throwables would falsely flag trusted internal failures. Aliases, nested causes, asynchronous
logs and indirect serialization are potential false negatives for syntactic patterns. A future
checker must run negative/positive variants against Java 25 records, sealed types, patterns,
generics and annotations. Today the existing JUnit/Gradle suite owns the protection. Building,
versioning and maintaining a whole-flow checker would have materially higher cost; no custom
blocking gate or CI wiring was approved or introduced.

### JQ-ACCOUNT-001 — Post-persistence errors cannot impersonate request validation

**Root cause / invariant:** Exception-handler scope crossed distinct authority phases.
**Before:** `AccountReservationV2GrpcService.reserve` placed request translation, the Account
reservation operation, protobuf response projection, and `responseObserver.onNext/onCompleted`
inside a single `try`, whose `IllegalArgumentException` catch returned `INVALID_ARGUMENT`.
An observer error after a persisted reservation could therefore be misreported as a definite
pre-reservation validation failure. Risk treats Account `INVALID_ARGUMENT` as terminal rejection.
**After:** request translation alone can produce that code; the operation/projection maps
unexpected errors to fixed `INTERNAL`; observer delivery occurs outside both catches and cannot
emit a second contradictory application response. Existing conflict, invariant and valid-request
result mappings are preserved.

**Rule candidate:** `CANDIDATE-ACCOUNT-GRPC-PHASE-CLASSIFICATION`; owner: Account gRPC adapter;
status: **report-only proposal**. Direct negative AST predicate: `responseObserver.onNext(...)`
appears in the same enclosing `try` as `reservationService.reserve(...)`, with a catch that
maps `IllegalArgumentException` to `Status.INVALID_ARGUMENT`. Proposed diagnostic:
`Response-delivery failures must not be classified as pre-reservation INVALID_ARGUMENT.` A
narrow ast-grep rule could catch this exact syntax; it cannot soundly determine transaction
boundaries or recognize callbacks through helpers/aliases, and would falsely flag pure,
side-effect-free handlers. Do not enable a repository-wide matching rule.

**Negative fixture:**
`AccountReservationV2GrpcServiceTest.responseObserverFailureAfterPersistenceIsNotAccountValidation`
uses a valid request, a real PostgreSQL reservation and an observer throwing
`IllegalArgumentException` on `onNext`; the old handler swallowed that exception and issued
`INVALID_ARGUMENT` (observed RED). **Positive fixtures:** the revised test requires no
second terminal callback, one reservation and Account outbox record, and stable request replay
(GREEN). `reserveDoesNotClassifyApplicationFailureAsInvalidRequest` protects fixed `INTERNAL`
for an application-side IAE; existing malformed-input tests protect legitimate
pre-reservation `INVALID_ARGUMENT`. These fixtures construct the Account application directly;
they do not independently certify a Spring-proxied transaction or deployed network session.

**Inventory / promotion:** one proven overbroad Account handler, now corrected (1→0 in its
owning adapter). A complete whole-repository scan of equivalent semantic flows is not claimed.
False positives include valid status handlers without persistence; false negatives include
indirect observer callbacks and multiple helper layers. Before enabling a custom rule, require
Java 25 syntax fixtures, measured existing hits, reviewed exclusions, demonstrated nonzero
Gradle/CI exit on the true negative and success on positives, owner approval, and a maintenance
plan. Existing Account JUnit tests run through the Gradle test suite and Java CI;
`staticAnalysis` remains a separate compiler/linter gate and does not execute these tests.
No new PMD setting, ruleset, analyzer or blocking CI step was added.

### JQ-RISK-007 — Contradictory terminal CAS must converge on one durable winner

**Smell / principle:** Incomplete concurrency contract coverage, not a proven production CAS
bug. The original PostgreSQL regression only raced two identical accepted decisions. It could
not detect a later change that returned a rejected loser as if it had committed, or inserted an
unearned Matching outbox record. **Before:** concurrent `ACCEPTED` versus `ACCEPTED` only.
**After:** `conflictingTerminalOutcomesConvergeOnOneJournalDecision` races `ACCEPTED` versus
`REJECTED` and deliberately makes each outcome win in one of two parameterized cases. Its
barrier guarantees both read `PENDING`; a bounded latch makes the losing update wait for the
preferred finalizer to **complete**. On successful return that completion follows its commit;
on exceptional return the test fails rather than assuming a commit occurred. Assertions cover
matching results, one
journal revision, the immutable replay, exactly one Matching outbox entry for `ACCEPTED` and
zero for `REJECTED`.

**Rule candidate:** `CANDIDATE-RISK-CAS-TERMINAL-OWNERSHIP`; owner: Risk admission transaction
module; status: **behavioral test only**. Desired predicate: version-guarded journal transition,
terminal Matching outbox update in the same local transaction, and read-after-rollback of the
winning terminal when CAS loses. Proposed diagnostic:
`A losing terminal writer must return the committed decision without adding an outbox event.`
No existing Java compiler, Error Prone, Checkstyle, PMD, SpotBugs or local ast-grep pattern can
prove database rollback, transaction scope, durable ordering and concurrent return values.

**Negative fixture proposal:** a test-only writer that omits the expected-version condition or
returns the losing in-memory decision; this source mutation has **not** been executed and is not
required to demonstrate a real production bug. **Positive executable fixture:** the real
PostgreSQL concurrency test described above, GREEN for both forced winner outcomes. Do not
mislabel this coverage expansion as a RED bug fix. **Inventory:** the scoped Risk journal update
uses `WHERE command_id = ? AND version = ?` and checks one affected row; the Account authority
has three other version-guarded update paths. This four-path inventory is not a whole-repository
proof. A global regex demanding `version` on every SQL `UPDATE` would falsely flag valid
append/inbox maintenance, and could miss dynamic SQL or wrapper calls. Real PostgreSQL tests are
the blocking owners; an AST-only substitute adds maintenance and false confidence. No new
CI/static-analysis gate or PMD policy modification is justified.

### Architecture and concurrency follow-ups (not certified)

The current Account reservation client already exposes a narrow `reserve(AdmissionCommand)`
interface returning the domain `ReservationOutcome`. Both synchronous Admission and Pending
Recovery obtain its decision outside the Risk transaction and reuse the same
`AdmissionLifecycleTransactions.finalizeAdmission` implementation. The latter hides journal CAS,
rollback and Matching outbox atomics behind a small transaction interface. Adding separate
`reserveValidated`, `finalizeRejection`, or transport-specific recovery adapters would expose
more phase knowledge to callers without a demonstrated second use case. **No new interface was
added.**

The new accepted-versus-rejected race checks *local Risk CAS*, not whether the real Account
authority could return contradictory decisions for one idempotent request. Account request-key
locking and `@Transactional` reservation suggest that outcome should be stable, but a concurrent
same-request test through the Spring proxy and real gRPC transport has not been executed here.
Also unverified: whether a reservation can transition to `RELEASED` while Risk still has an
old `PENDING` row. Account replays current lifecycle state; Risk's adapter accepts only
`RESERVED`/`FILLED` states as an accepted reservation. A real reachable trace would be needed
before changing this domain contract. Likewise, `TransactionTemplate` defaults to participating
in an ambient transaction; present admission callers do not create one, but a future caller
with an outer transaction would require an explicit rollback/re-read review. None of these
conditional concerns authorizes state-machine changes or a global static ban.

Finally, a *successful* Account RPC with an explicit `REJECTED` state supplies `reasonDetail`
to Risk. Current Account producers use fixed business descriptions, but historical or externally
altered Account rows could contain other text. This is a conditional trust-policy gap, not a
confirmed secret leak or approval to replace existing public rejection details. Define an
allowlist and backward-compatibility contract before deciding whether to sanitize that payload.
The integrated, deployed Account→Risk→Gateway FIX network and crash-recovery scenarios remain
outside the scope of these focused Local tests.

### Incremental refactor verification — 2026-11-30

Work began at shared `master` HEAD `1bb48d37`; another actor subsequently advanced HEAD to
`455790e8`. This is a live dirty worktree, not a clean-source certification. The new P2 and
Account phase-boundary tests were first run against the former implementations and gave
specific nonzero RED results, then ran GREEN after their corresponding changes. The new mixed
CAS test was GREEN from its first run; it closes a coverage gap, not a confirmed production bug.

| Source-aligned Local command or check | Observed result |
|---|---|
| `./gradlew :services:account-service:test :services:risk-service:test :services:quickfix-gateway:test --console=plain --max-workers=1` | Exit 0; Account 164/164, Risk 219/219, Gateway 279/279, 662 total, no failed/error/skipped tests |
| `./gradlew -q staticAnalysis --console=plain --max-workers=1`, first pass | Nonzero: two Checkstyle `CustomImportOrder` warnings in the new Account import block |
| The same `staticAnalysis` task after fixing imports | Exit 0; no PMD/Checkstyle/Error Prone/SpotBugs policy changes |
| Scoped `git diff --check` | Exit 0 |

Local tests run against the current executable source and PostgreSQL fixtures, not deployed
Account→Risk→Gateway FIX networking, external broker state, or hosted CI. Shared Gradle XML is
mutable; retain the command and observed exit rather than treating it as immutable evidence.

**P2 RED/GREEN command provenance.** These were observed against successive uncommitted source
states in the shared `master` worktree. The project HEAD advanced from `1bb48d37` to
`455790e8` during the work; neither HEAD alone reconstructs the intermediate dirty source.
There is no claim of an archived immutable RED tree, hosted CI run, or deployed RPC evidence.

| Behavior and exact focused command | RED observed before the targeted fix | GREEN observed after the targeted fix |
|---|---|---|
| Risk safe cause category: `./gradlew :services:risk-service:test --tests 'com.simplematch.riskservice.admission.OrderAdmissionApplicationServiceTransactionTest.unexpectedAccountValidationKeepsPendingForReconciliation' --console=plain --max-workers=1` | 1 test failed, `AssertJMultipleFailuresError` at then-current test line 575; Gradle exit 1 because the synthetic exception lacked the required safe underlying type | Same command exit 0; new diagnostic category present, secret text and raw cause absent |
| Account observer phase: `./gradlew :services:account-service:test --tests 'com.simplematch.accountservice.grpc.AccountReservationV2GrpcServiceTest.responseObserverFailureAfterPersistenceIsNotAccountValidation' --console=plain --max-workers=1` | 1 test failed with `AssertionError` at then-current test line 131; Gradle exit 1 because the former catch swallowed the observer failure and reported `INVALID_ARGUMENT` | Same command exit 0; observer exception no longer produces a second application result, persisted reservation/outbox replay unchanged |
| Mixed CAS: `./gradlew :services:risk-service:test --tests 'com.simplematch.riskservice.admission.OrderAdmissionApplicationServiceTransactionTest.conflictingTerminalOutcomesConvergeOnOneJournalDecision' --console=plain --max-workers=1` | Not run RED: this is new regression coverage of an existing contract | Exit 0, including subsequent deterministic accepted-winner and rejected-winner cases |
