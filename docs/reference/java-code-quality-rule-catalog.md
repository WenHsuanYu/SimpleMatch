# Java code quality rule catalog

This catalog defines behavioral quality contracts and static-analysis boundaries. The canonical PMD configuration is
`config/pmd/simplematch-design.xml`. Any PMD rule/property/threshold/priority/exclusion change
requires per-change human approval under `AGENTS.md`; this catalog does **not** authorize a gate.

## Enforcement model

`./gradlew -q check -x test` compiles project-owned Java 25 main, test and test-fixture
sources with Error Prone, and runs the configured PMD, Checkstyle, and SpotBugs analyses
on each of those handwritten source sets. Generated and vendored Java is excluded.
The Gradle conventions live in `simplematch.java-conventions.gradle.kts` and
`simplematch.java-quality.gradle.kts`; Java Verification calls `check` in `.github/workflows/ci-java.yml`.
The [Error Prone patch and OpenRewrite assessment](../plans/java-errorprone-openrewrite-evaluation.md)
records why suggested fixes must first be generated and reviewed rather than applied in place.
The `config/ast-grep/` rule set (`sgconfig.yml`, rules under `config/ast-grep/rules/`, and fixtures under `config/ast-grep/tests/`, pinned to ast-grep 0.45.0) defines custom rules to prevent deprecated APIs, unsafe Kafka consumer configuration, raw JDBC statement usage, and session/infrastructure anti-patterns (including `deprecated-java-apis.yml`, `kafka-consumer-auto-commit.yml`, `no-raw-jdbc-statements.yml`, and `session-and-infra-safety.yml`). Agents should follow these rules when writing or editing Java and native C++ code. It is currently standalone (no Gradle `sourceLint` task is registered) and is not selected by Hosted Java Verification or `check -x test`. This is distinct from the PMD/Checkstyle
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
arbitrary indirection, all deprecated APIs, or transaction/ACK ordering.
The raw JDBC statement rules (`no-raw-jdbc-statements.yml`) reject direct
`prepareStatement(...)`, `createStatement(...)`, and `prepareCall(...)` calls as well as
`import java.sql.*;` wildcard imports across Java sources, plus `DriverManager.getConnection(...)`
and `Connection.setAutoCommit(...)` in production `src/main` sources, enforcing Spring `DataSource`,
`JdbcClient`, `JdbcTemplate`, `TransactionTemplate`, and `JdbcTestUtils` instead of manual JDBC
connection, transaction, and resource management. Because ast-grep is syntactic, it matches by
method name rather than receiver type resolution and does not inspect reflective `Proxy` wrappers
(such as `QueryReadTestDataSource`) or SQL string semantics.
The session and infrastructure safety rules (`session-and-infra-safety.yml`) reject
`LocalDate.now(...)` (preventing clock-selected trading days under Spec `#386` and non-deterministic
date tests) and `Admin.describeConsumerGroups(...).all()` (which fails the entire batch with
`GroupIdNotFoundException` when any group is not yet created; callers must inspect per-group
futures via `.describedGroups()`).
This rule set targets **ast-grep 0.45.0** and can be run directly with `ast-grep scan --config config/ast-grep/sgconfig.yml` (and verified against its fixtures with `ast-grep test --skip-snapshot-tests --config config/ast-grep/sgconfig.yml`) when `ast-grep` is installed locally.

Java name resolution and import collisions remain the responsibility of the compiler, configured analyzers and code review.

Error Prone currently makes `MissingOverride`, `EqualsGetClass`, and
`FutureReturnValueIgnored` errors. Checkstyle is configured with `maxWarnings = 0`,
a trimmed `config/checkstyle/checkstyle.xml` rule set (with formatting and whitespace
checks removed, while retaining 12 Javadoc formatting/structure checks and `ParameterNumber` with `max=7`), a non-optional `${config_loc}/suppressions.xml` filter,
and a `BeforeExecutionExclusionFileFilter` excluding `build/generated`.
PMD prepends the Java toolchain's `lib/jrt-fs.jar` to its `classpath`, and its
`CyclomaticComplexity` rule is already blocking. SpotBugs wires each source set's
`runtimeClasspath` into `auxClassPaths`. The ast-grep scan detects only
the specified syntactic forms; semantic contracts still require behavioral tests.

## Behavioral review contracts

| Boundary | Required contract | Decisive test owner |
| --- | --- | --- |
| Risk upstream error mapping | Never forward arbitrary upstream RPC descriptions; fixed client-safe business detail. Distinguish conflict, validation, invariant, temporary outage and unexpected error. | `GrpcAccountReservationClientErrorMappingTest` |
| Risk rejection response | Assert command/order/account/instrument, reason, event identity, correlation, schema and timestamp; no false acceptance. | `GrpcOrderAdmissionServiceFailureMappingTest` |
| Risk transport mapping | Preserve safe error mapping and UNKNOWN outcomes. Only SubmitNewOrder and SubmitCancel have native UNAVAILABLE retry under one logical deadline; overload and other failures do not get configured retries. | Risk failure mapping and `GrpcRiskResilienceIntegrationTest` |
| Risk terminal durability | After PENDING, a valid Account business rejection finalizes durably before terminal response; failed finalization or unexpected post-journal validation remains PENDING with no Matching outbox. Preserve replay and original instrument. | Real Account gRPC/PostgreSQL and `OrderAdmissionApplicationServiceTransactionTest` |
| Risk diagnostics | Preserve a safe local exception-type hint without untrusted message or raw cause chain. External INTERNAL remains fixed. | `unexpectedAccountValidationKeepsPendingForReconciliation` |
| Account gRPC phases | Only request translation produces pre-reservation INVALID_ARGUMENT; unexpected operation/projection failure is INTERNAL. Observer delivery after persistence cannot emit a second contradictory response. | `GrpcReservationServiceTest` |
| Risk terminal CAS | Competing ACCEPTED/REJECTED decisions converge on one committed winner. Loser returns durable result after rollback; one revision, one outbox for ACCEPTED and none for REJECTED. | `conflictingTerminalOutcomesConvergeOnOneJournalDecision` on real PostgreSQL |

These contracts depend on data flow, remote authority and transactions. An AST-only rule cannot prove them. Do not add a generic taint/transaction checker or blanket exception/SQL syntax ban without a demonstrated need and capability.

Each proposed new static rule requires an explicit AST/typed/data-flow predicate,
scope, owner, Java 25 feature support, and independent positive and negative
fixtures. Inventory violations across the complete in-scope repository, measure
both false positives and false negatives, prove nonzero Gradle/CI exit for
negative input and successful exit for valid input, and document upgrade and
maintenance cost. Keep the candidate report-only until the responsible
maintainer explicitly authorizes a blocking policy change. This catalog does
not introduce a new blocking rule, suppression or PMD threshold.

## Open architecture and concurrency questions

Synchronous Admission and Pending Recovery use the same narrow Account reservation port and terminal transaction module. Do not introduce transport-specific finalizers without a distinct use case.

Determine whether real Account authority can return contradictory decisions for one idempotent request through concurrent Spring-proxied gRPC reservation calls.
Assess whether RELEASED can occur while Risk remains PENDING, given Account replays current lifecycle state and Risk accepts RESERVED/FILLED. An ambient outer transaction at a future caller also requires rollback/re-read review. Do not change state machines without a reachable trace and approval.

A successful Account RPC returning explicit REJECTED supplies reasonDetail to Risk. Define the trust/allowlist and compatibility contract for that payload before changing public rejection details.

### Current verification boundary

Actual Java service suites and blocking static analysis own these behaviors. Focused tests do not certify deployed Account-to-Risk-to-Gateway FIX networking, broker recovery, or complete Local acceptance.
