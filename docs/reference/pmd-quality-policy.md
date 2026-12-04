# PMD quality policy

`./gradlew -q staticAnalysis` runs PMD 7.24.0 and the existing Checkstyle and
SpotBugs gates against **all project-owned Java** in each configured module's
`src/main/java`, `src/test/java`, and `src/testFixtures/java` source sets. Future
Java source sets registered with the shared quality plugin receive the same
blocking tasks. This scope includes legacy test code and the full Kubernetes
test source set; its former CDC/Unified-only allowlist was retired on 2026-12-03.
Generated Java, including protobuf and gRPC output under `build/generated/`, is
excluded. Third-party sources must reside outside the owned source roots or in
clearly marked `generated`, `vendor`, `third_party`, or `third-party` subdirectories.
External dependency JARs are available for type resolution but are not analysis
targets. Reports remain under each module's `build/reports/` and CI uploads them.

Keep the sole canonical PMD ruleset at `config/pmd/simplematch-design.xml`.
Every `pmd*` task imports **entire PMD 7.24.0 Java categories**, not a hand-maintained
enumeration of individual rules: `errorprone`, `bestpractices`, `multithreading`,
`performance`, `security`, `design`, plus `codestyle` to retain existing style coverage.
`ruleSets = emptyList()` disables Gradle's built-in default lists; `ruleSetFiles` supplies
this one explicit category policy. The old 48-rule enumeration is historical, not the
current set. Category inclusion deliberately tracks every rule in the pinned PMD version;
a PMD upgrade may add or deprecate rules and therefore requires review of the resulting
effective rule set before approval. CI runs `staticAnalysis` and the included-build
tests; `PmdPolicyTest` validates category references rather than an enumerated count.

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
All remaining category rules retain PMD 7.24.0's default properties and individual priorities,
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

The former `config/pmd/completed-parameter-safety.xml` was temporary migration debt, not a second
policy source, and has been removed. PMD's existing `ExcessiveParameterList` rule is the sole
automated parameter-count gate and retains PMD's default threshold of ten.
Before adding another gate, obtain separate explicit approval for a change to the
[canonical policy](../adr/0001-pmd-quality-policy.md).
This applies to Checkstyle `ParameterNumber`, a `parameterSafetyMain` Gradle task, and other parameter-count gates.

PMD, Checkstyle, SpotBugs, and Error Prone are blocking for handwritten Java in the
configured source sets. Error Prone's warning backlog was cleared before `allErrorsAsWarnings` was removed;
`build-logic/src/test/kotlin/com/simplematch/gradle/ErrorPronePolicyTest.kt` now proves that a
handwritten `MissingOverride` finding fails the `staticAnalysis` lifecycle through `compileJava`
while generated-source boundaries remain outside the gate. PMD dependencies are version-locked
in every Java module. For the protobuf-contracts module, SpotBugs selects all handwritten
contract classes, even when their package also contains generated protobuf types. Parsed
handwritten declarations and bytecode source-file metadata identify the classes to analyze;
generated class files remain available only for type resolution. `staticAnalysis` depends
on source-set compilation and all three analyzers for each source set, including fixtures.

The `MutableStaticState` rule prohibits non-private, non-final static fields in production
Java. It is a narrow source-level encapsulation check, not a general concurrency proof.
Private mutable static fields and a final reference to a mutable object remain outside its
predicate. The first change was verified through an isolated PMD baseline and red/green
source fixtures, with the exact `MutableStaticState` report confirming the failure.
For a separately developer-approved rollback, remove only the affected rule, record the
reason in the ADR, and rerun the structural policy test and Java quality gates. Do not
restore a fixed numeric expectation, weaken another rule, or conceal the finding with a
broad suppression.

## Checkstyle, Error Prone and suppression inventory (2026-12-03)

Checkstyle 14.1.0 uses a **locally modified Google Java Style** configuration at
`config/checkstyle/checkstyle.xml`, not the untouched upstream `google_checks.xml`.
Compared with the Checkstyle 14.1.0 bundled file, the project omits
`ArrayBracketNoWhitespace` and `MultilineCommentLeadingAsteriskPresence`, replaces
`GoogleMethodName` with an adjusted `MethodName`, modifies the local-variable naming
patterns, and adds `UnnecessaryFullyQualifiedType`. Its Google-style line limit is
100 characters. `maxWarnings = 0` makes the configured warnings blocking.

The configuration contains Google-style suppression/XPath and nearby-comment
filters. The Gradle convention supplies `config/checkstyle/suppressions.xml` as
`org.checkstyle.google.suppressionfilter.config`, matching the Checkstyle XML
property. The suppression file only matches `**/build/generated/**` paths;
generated and vendored Java are independently excluded at the source-selection
boundary. This does not imply that arbitrary `@Generated` Java is excluded.

Error Prone retains three project-enforced ERROR checks: `MissingOverride`,
`EqualsGetClass`, and `FutureReturnValueIgnored`. It excludes generated, vendor,
third-party and external-source paths, not entire application modules.
SpotBugs has five active field-specific `EI_EXPOSE_REP2` entries in its XML
filter. Two additional `@SuppressFBWarnings` annotations in
`RiskMatchingScenario.Scenario` target `EI_EXPOSE_REP2` at the record constructor
and `EI_EXPOSE_REP` at the protobuf message accessor; both document immutable
protobuf values. No general PMD `//NOPMD` or Java `@SuppressWarnings` exception
was found in the project-owned Java inventory at this inspection.

## Finding disposition

Treat each static-analysis finding as a design signal.
First consider a source fix through ownership, encapsulation, validation, or a narrower interface.

The initial inventory was resolved by centralizing PostgreSQL URI parsing in
`PostgresJdbcUrl`, extracting platform and v2 new-order validation modules, and enabling the policy
for handwritten protobuf contracts. As of the 2026-08-03 quality-ratchet verification, production
source contains no `@SuppressWarnings` or `//NOPMD` entries. The former compatibility-publisher
exception was removed together with the retired Gateway publication path; new production code must
not add an exception merely to satisfy a rule.

SpotBugs runs all default detectors with `Effort.MAX` and `Confidence.MEDIUM` and loads
FindSecBugs through the native `spotbugsPlugins` configuration. Detector IDs are not
manually enumerated. Medium remains the plugin's default reporting threshold; Max
increases analysis effort, memory use and potential findings. Existing failures remain
blocking, and no blanket baseline or `ignoreFailures` setting is enabled.

SpotBugs mutable-exposure review is tracked by issue #31. The former class-wide
`EI_EXPOSE_REP`/`EI_EXPOSE_REP2` exclusions were removed. The only retained entries in
`config/spotbugs/exclude.xml` are five field-scoped `EI_EXPOSE_REP2` matches for private-final
infrastructure collaborators: the JDBC template, repository and transaction ports,
and WAL appender. These references are required Spring/JDBC/WAL protocol collaborators,
have no accessors or payload-returning boundary, and therefore cannot expose mutable domain data.
Each entry records its owning area, the no-external-exposure rationale, and the retirement
condition (an immutable executor/port). Focused ownership tests cover account lifecycle payload
copies, risk outbox payload copies, and fresh WAL replay collections.

Do not add a package-wide suppression or a broad baseline. A new
exception must be attached to the smallest class or method that owns the behavior and include a
reason plus its retirement condition. SpotBugs exclusions follow the same owner-and-retirement
rule and must remain field- or symbol-scoped.
