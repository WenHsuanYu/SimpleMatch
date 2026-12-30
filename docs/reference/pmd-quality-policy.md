# PMD quality policy

`./gradlew -q check -x test` runs PMD 7.30.0 and the existing Checkstyle and
SpotBugs gates against **all project-owned Java** in each configured module's
`src/main/java`, `src/test/java`, and `src/testFixtures/java` source sets. Future
Java source sets registered with the shared quality plugin receive the same
blocking tasks. This scope includes legacy test code and the full Kubernetes
test source set.
Generated Java, including protobuf and gRPC output under `build/generated/`, is
excluded. Third-party sources must reside outside the owned source roots or in
clearly marked `generated`, `vendor`, `third_party`, or `third-party` subdirectories.
External dependency JARs are available for type resolution but are not analysis
targets. Reports remain under each module's `build/reports/` and CI uploads them.

Keep the sole canonical PMD ruleset at `config/pmd/simplematch-design.xml`.
Every `pmd*` task imports **entire PMD 7.30.0 Java categories**, not a hand-maintained
enumeration of individual rules: `errorprone`, `bestpractices`, `multithreading`,
`performance`, `security`, `design`, plus `codestyle` to retain existing style coverage.
`ruleSets = emptyList()` disables Gradle's built-in default lists; `ruleSetFiles` supplies
this one explicit category policy. Category inclusion deliberately tracks every rule in the pinned PMD version;
a PMD upgrade may add or deprecate rules and therefore requires review of the resulting
effective rule set before approval. CI runs the blocking `check` lifecycle;
build conventions are verified by real project compilation and analysis tasks.

The Gradle PMD `rulesMinimumPriority` is **2**: priority 1–2 rules
remain blocking, while priority 3–5 rules are not evaluated. The selected threshold
filters by a rule's configured priority; it does not change individual rule priorities.

The approved `codestyle` exclusions are `CommentDefaultAccessModifier`,
`UseExplicitTypes`, `LocalVariableCouldBeFinal` and `MethodArgumentCouldBeFinal`.
The latter two are optional local/parameter declaration-style preferences, not
proofs of observable immutability; the explicit exclusions avoid mass source-only
modifier edits. The approved `design` exclusions are `LawOfDemeter`
(syntactic method chains alone do not prove ownership violations),
`InvalidJavaBean` (no configured JavaBeans package contract) and
`LoosePackageCoupling` (no configured package/class access boundary).
All remaining category rules retain PMD 7.30.0's default properties and individual priorities,
subject to the Gradle priority-2 reporting threshold, including
`DataClass`, `CouplingBetweenObjects` (default 20),
`AvoidUncheckedExceptionsInSignatures`, `SignatureDeclareThrowsException`,
`ImmutableField`, `SingularField`, and `ExcessivePublicCount` (default 45).
Do not blanket-exclude these based solely on framework usage. Review candidate false
positives individually, especially DTOs, Jakarta Persistence entities and concurrent code.
The included `DoNotUseThreads` rule describes J2EE environments, whereas this application
owns its own threads; any exclusion requires separate rule-specific authorization.
Any future exclusion or threshold adjustment requires a source-backed rationale, a named
owner and explicit maintainer approval; PMD category imports are not permission to
silently reduce enforcement.

PMD's `ExcessiveParameterList` retains its default threshold of ten but has
priority 3 in PMD 7.30.0 and is not evaluated at the current priority-2 threshold.
Parameter safety remains a [design-review responsibility](../development/domain-parameter-safety-refactor.md);
Checkstyle actively enforces `ParameterNumber` (`max = 7`) in `config/checkstyle/checkstyle.xml`.
Before elevating the PMD rule or adding a new parameter-count gate, obtain separate explicit approval for a change to the
[canonical policy](../adr/0001-pmd-quality-policy.md).

PMD, Checkstyle, SpotBugs, and Error Prone are blocking for handwritten Java in the
configured source sets. Error Prone blocks `MissingOverride`, `EqualsGetClass`,
and `FutureReturnValueIgnored` during Java compilation; generated-source boundaries
remain outside the gate. PMD dependencies are version-locked
in every Java module. For the protobuf-contracts module, SpotBugs selects all handwritten
contract classes, even when their package also contains generated protobuf types. Ordinary
source sets use their native compiled output without parsing declarations or class metadata.
For mixed source outputs, parsed handwritten declarations and bytecode source-file metadata
identify the classes to analyze; generated class files remain available only for type resolution.
Native `check` includes source-set compilation and all three analyzers for each
source set, including fixtures.

The `MutableStaticState` rule detects non-private, non-final static fields
when evaluated. It is a narrow source-level encapsulation check, not a general concurrency proof.
Private mutable static fields and a final reference to a mutable object remain outside its
predicate. Both it and `AssignmentToNonFinalStatic` have default priority 3
in PMD 7.30.0 and are not evaluated under the current threshold. Review
mutable-state ownership by contract.
For a separately developer-approved rollback, remove only the affected rule, record the
reason in the ADR, and rerun the Java quality gates. Do not
restore a fixed numeric expectation, weaken another rule, or conceal the finding with a
broad suppression.

## Checkstyle, Error Prone and suppression inventory

Checkstyle 14.5.0 uses a **locally trimmed** configuration at
`config/checkstyle/checkstyle.xml` (not the untouched upstream `google_checks.xml`).
Formatting, whitespace, and `LineLength` checks have been removed; it retains
`ParameterNumber` (`max = 7`), `MethodName`, `UnnecessaryFullyQualifiedType`,
and 12 Javadoc checks. `maxWarnings = 0` makes the configured warnings blocking.

The configuration uses a non-optional `SuppressionFilter` pointing to
`${config_loc}/suppressions.xml` (configured via `configDirectory = rootDir.dir("config/checkstyle")`
in `simplematch.java-quality.gradle.kts`) and excludes `build/generated` paths via
`BeforeExecutionExclusionFileFilter`. Generated and vendored Java are independently
excluded at the source-selection boundary. This does not imply that arbitrary
`@Generated` Java is excluded.

Error Prone retains three project-enforced ERROR checks: `MissingOverride`,
`EqualsGetClass`, and `FutureReturnValueIgnored`. It excludes generated, vendor,
third-party and external-source paths, not entire application modules.
SpotBugs runs with `-maxRank 10` (configured in `simplematch.java-quality.gradle.kts`)
and has 5 `<Match>` entries in `config/spotbugs/exclude.xml`: 1 package exclusion
(`~com\.simplematch\.proto(\..*)?`) and 4 field-specific `EI_EXPOSE_REP2` entries.
No blanket PMD `//NOPMD` or Java `@SuppressWarnings` exceptions are permitted.

## Finding disposition

Treat each static-analysis finding as a design signal.
First consider a source fix through ownership, encapsulation, validation, or a narrower interface.

For PMD findings, inspect the actual rule predicate and domain contract before
changing production source. Do not introduce a suppression merely to satisfy a rule.

SpotBugs runs all default detectors with `Effort.MAX`, `Confidence.MEDIUM`, and
`-maxRank 10`, and loads FindSecBugs through the native `spotbugsPlugins` configuration.
Detector IDs are not manually enumerated. Medium remains the plugin's default reporting
threshold; Max increases analysis effort, memory use and potential findings. Existing
failures remain blocking, and no blanket baseline or `ignoreFailures` setting is enabled.

`config/spotbugs/exclude.xml` contains 1 package exclusion
(`~com\.simplematch\.proto(\..*)?`) and 4 field-scoped `EI_EXPOSE_REP2` matches for
private-final infrastructure collaborators: the JDBC template, repository and transaction ports.
These references are required Spring/JDBC protocol collaborators,
have no accessors or payload-returning boundary, and therefore cannot expose mutable domain data.
Each entry records its owning area, the no-external-exposure rationale, and the retirement
condition (an immutable executor/port). Focused ownership tests cover account lifecycle payload
copies and risk outbox payload copies.

Do not add a package-wide suppression or a broad baseline. A new
exception must be attached to the smallest class or method that owns the behavior and include a
reason plus its retirement condition. SpotBugs exclusions follow the same owner-and-retirement
rule and must remain field- or symbol-scoped.
