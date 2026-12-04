# Java code-quality evaluation and test provenance (historical)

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
