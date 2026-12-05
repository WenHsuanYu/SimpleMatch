import org.springframework.boot.gradle.tasks.bundling.BootBuildImage
import org.springframework.boot.gradle.tasks.bundling.BootJar
import java.util.UUID
import org.gradle.process.CommandLineArgumentProvider
import com.github.spotbugs.snom.SpotBugsTask
import org.gradle.api.tasks.testing.TestDescriptor
import org.gradle.api.tasks.testing.TestListener
import org.gradle.api.tasks.testing.TestResult

plugins {
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

// All owned test classes are analyzed. Keep the CDC test-input and analyzer-error
// evidence that originally guarded the smaller verification subset.
tasks.named<SpotBugsTask>("spotbugsTest") {
    doFirst {
        require(!requireNotNull(classes).isEmpty) {
            "SpotBugs must analyze nonempty compiled test classes"
        }
    }
    doLast {
        val report = layout.buildDirectory.file("reports/spotbugs/test.xml").get().asFile
        val xml = report.readText()
        // Some SpotBugs versions emit total_classes=0 despite processing inputs.
        // Require actual report inputs and absence of analyzer errors instead.
        require(requireNotNull(classes).files.all { xml.contains("<Jar>${it.absolutePath}</Jar>") }) {
            "SpotBugs report omitted compiled test classes: ${report.path}"
        }
        require(xml.contains("<Errors errors=\"0\" missingClasses=\"0\"")) {
            "SpotBugs reported analysis errors: ${report.path}"
        }
    }
}

dependencies {
    testImplementation(project(":tools:recovery-evidence-verifier"))
    implementation(platform(libs.spring.boot.bom))
    implementation(libs.jackson.databind)
    implementation(libs.jackson.dataformat.yaml)
    implementation(project(":shared-java:market-reference-contract"))
    implementation(project(":shared-java:simplematch-contracts"))
    implementation(project(":tools:postgresql-bootstrap"))
    implementation(project(":tools:postgresql-migration"))
    implementation(project(":tools:risk-matching-e2e-verifier"))
    testImplementation(testFixtures(project(":services:quickfix-gateway")))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
}

val completeVerification = gradle.startParameter.taskNames.any {
    it.substringAfterLast(':') == "verifyAll"
}
val focusedUnifiedVerification = gradle.startParameter.taskNames.any {
    it.substringAfterLast(':') in setOf("verifyKubernetesUnifiedFocused", "kubernetesUnifiedFocusedTest")
}
val scenario = providers.gradleProperty("kubernetesScenario")
    .orElse(if (completeVerification || focusedUnifiedVerification) "resting-buy" else "risk-command").get()
require(scenario in setOf("risk-command", "resting-buy")) { "Unsupported Kubernetes scenario" }
require(!completeVerification || scenario == "resting-buy") {
    "Complete verification requires the resting-buy Kubernetes business scenario."
}
require(!focusedUnifiedVerification || scenario == "resting-buy") {
    "Unified Market Data focused fault verification requires resting-buy source and images."
}
val javaServices = if (scenario == "resting-buy")
    listOf("account-service", "risk-service", "persistence", "quickfix-gateway",
        "unified-market-data", "query-service")
else listOf("account-service", "risk-service")
// Unified is a Java application with its own pinned Dockerfile, not a Spring Boot bootJar.
val bootServices = javaServices.filterNot { it == "unified-market-data" }

// Local verification uses the Native Docker Engine. Do not inherit a stale
// Docker Desktop context from a shell or an earlier workstation session.
val dockerContext = providers.gradleProperty("kubernetesDockerContext").orElse("default")
// Only an explicit local opt-in changes BuildKit RUN networking. Hosted CI uses its default.
val dockerBuildNetwork = providers.gradleProperty("kubernetesBuildNetwork").orElse("default").get()
require(dockerBuildNetwork in setOf("default", "host")) {
    "Unsupported Kubernetes Docker build network"
}
require(dockerBuildNetwork != "host" || dockerContext.get() == "default") {
    "Host build networking requires Native Docker context default"
}

tasks.withType<Test>().configureEach {
    systemProperty("verificationRepoRoot", rootProject.projectDir.absolutePath)
}

tasks.test { useJUnitPlatform { excludeTags("kubernetes-live", "manifest") } }

val manifestTest = tasks.register<Test>("manifestTest") {
    group = "verification"
    description = "Validates Local manifests with content-pinned tools and strict schemas."
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("manifest") }
    failOnNoDiscoveredTests.set(true)
    filter.isFailOnNoMatchingTests = true
    addTestListener(object : TestListener {
        override fun beforeSuite(suite: TestDescriptor) = Unit
        override fun beforeTest(test: TestDescriptor) = Unit
        override fun afterTest(test: TestDescriptor, result: TestResult) = Unit
        override fun afterSuite(suite: TestDescriptor, result: TestResult) {
            if (suite.parent != null) return
            check(result.testCount > 0L && result.skippedTestCount == 0L) {
                "Kubernetes manifest verification must execute nonempty, unskipped tests."
            }
        }
    })
    inputs.dir(rootProject.file("deploy/k8s"))
    inputs.file(rootProject.file("config/manifest-check.json"))
    outputs.upToDateWhen { false }
    outputs.cacheIf { false }
    maxParallelForks = 1
    mustRunAfter(tasks.test)
}

rootProject.tasks.register("manifestCheck") {
    group = "verification"
    description = "Checks Local rendered manifests before live verification."
    dependsOn(manifestTest)
}

val kubernetesTest = tasks.register<Test>("kubernetesTest") {
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("kubernetes-live") }
    filter {
        includeTestsMatching("com.simplematch.tools.kubernetes." +
            if (scenario == "resting-buy") "RestingBuyKubernetesTest" else "RiskCommandKubernetesTest")
    }
    outputs.upToDateWhen { false }
    failOnNoDiscoveredTests.set(true)
    filter.isFailOnNoMatchingTests = true
    val selectedClass = if (scenario == "resting-buy") "RestingBuyKubernetesTest"
        else "RiskCommandKubernetesTest"
    val executedClasses = mutableSetOf<String>()
    addTestListener(object : TestListener {
        override fun beforeSuite(suite: TestDescriptor) = Unit
        override fun beforeTest(test: TestDescriptor) = Unit
        override fun afterTest(test: TestDescriptor, result: TestResult) {
            test.className?.substringAfterLast('.')?.let(executedClasses::add)
        }
        override fun afterSuite(suite: TestDescriptor, result: TestResult) {
            if (suite.parent != null) return
            check(result.testCount > 0L && result.skippedTestCount == 0L &&
                selectedClass in executedClasses) {
                "Kubernetes verification must execute the selected scenario without skips: $selectedClass"
            }
        }
    })
    maxParallelForks = 1
    providers.gradlePropertiesPrefixedBy("kubernetes").get().forEach { (name, value) ->
        systemProperty(name, value)
    }
}

// Deliberately separate from Gate 4/5/6. This run exercises #270's focused optional
// Market Data outage and public critical FIX continuity only, on a fresh owned Local cluster.
val kubernetesUnifiedFocusedTest = tasks.register<Test>("kubernetesUnifiedFocusedTest") {
    group = "verification"
    description = "Runs the Local-only #270 public FIX/Unified outage/replay contract."
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("unified-market-data-focused") }
    filter {
        includeTestsMatching("com.simplematch.tools.kubernetes.UnifiedMarketDataIsolationKubernetesTest")
    }
    failOnNoDiscoveredTests.set(true)
    filter.isFailOnNoMatchingTests = true
    val executedClasses = mutableSetOf<String>()
    addTestListener(object : TestListener {
        override fun beforeSuite(suite: TestDescriptor) = Unit
        override fun beforeTest(test: TestDescriptor) = Unit
        override fun afterTest(test: TestDescriptor, result: TestResult) {
            test.className?.substringAfterLast('.')?.let(executedClasses::add)
        }
        override fun afterSuite(suite: TestDescriptor, result: TestResult) {
            if (suite.parent != null) return
            check(result.testCount > 0L && result.skippedTestCount == 0L &&
                "UnifiedMarketDataIsolationKubernetesTest" in executedClasses) {
                "Focused Unified verification must execute its selected scenario without skips."
            }
        }
    })
    outputs.upToDateWhen { false }
    maxParallelForks = 1
    providers.gradlePropertiesPrefixedBy("kubernetes").get().forEach { (name, value) ->
        systemProperty(name, value)
    }
}

// Each invocation builds unique image references and executes live checks anew.
// Use a unique, local-purpose tag for each live run. Source identity is bound
// separately by the existing source fingerprint and image digest checks.
val imageTag = providers.gradleProperty("kubernetesImageTag")
    .orElse("local-" + UUID.randomUUID().toString().take(12)).get()
val receipt = rootProject.file(providers.gradleProperty("kubernetesBuildReceipt")
    .orElse("out/kubernetes-build/" + UUID.randomUUID() + "/inputs.json").get())
val runProperties = providers.gradlePropertiesPrefixedBy("kubernetes").get() + mapOf(
    "verificationRepoRoot" to rootProject.projectDir.absolutePath,
    "kubernetesScenario" to scenario,
    "kubernetesImageTag" to imageTag,
    "kubernetesBuildReceipt" to receipt.absolutePath,
    "kubernetesEvidence" to providers.gradleProperty("kubernetesEvidence")
        .orElse("out/verification/kubernetes/" + UUID.randomUUID()).get())
fun registerBuildInputs(name: String, operation: String) = tasks.register<JavaExec>(name) {
    group = "verification"
    workingDir(rootProject.projectDir)
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set("com.simplematch.tools.kubernetes.KubernetesBuildInputs")
    systemProperties(runProperties)
    doFirst { systemProperty("kubernetesDockerContext", dockerContext.get()) }
    args(operation)
}
val preflight = registerBuildInputs("kubernetesBuildPreflight", "begin")
preflight.configure { dependsOn(manifestTest) }
val platformImages = registerBuildInputs("acquireKubernetesPlatformImages", "pull")
platformImages.configure { dependsOn(preflight) }
var previous: TaskProvider<out Task> = platformImages
for (service in bootServices) {
    evaluationDependsOn(":services:$service")
    val owner = project(":services:$service")
    val predecessor = previous
    previous = owner.tasks.register<BootBuildImage>("bootBuildKubernetesImage") {
        dependsOn(predecessor)
        archiveFile.set(owner.tasks.named<BootJar>("bootJar").flatMap { it.archiveFile })
        imageName.set("simplematch/$service:$imageTag-boot")
        // Retain Paketo CNB image building while preventing :latest builder drift.
        builder.set("docker.io/paketobuildpacks/builder-noble-java-tiny@sha256:0f0f579dc8d5aacdb93694e95eb9bb11f7b8441c0ff6e36137a82d3e104ed909")
        // Local Kubernetes uses explicit Secret/env configuration, not CNB service bindings.
        // Avoid an unnecessary network download that can fail before any business checks run.
        environment.put("BP_SPRING_CLOUD_BINDINGS_DISABLED", "true")
        docker {
            host.set(dockerContext.map { selected ->
                providers.exec {
                    commandLine("docker", "context", "inspect", selected, "--format",
                        "{{.Endpoints.docker.Host}}")
                }.standardOutput.asText.get().trim()
            })
        }
    }
}
fun dockerBuild(name: String, arguments: List<String>): TaskProvider<Exec> {
    val predecessor = previous
    val task = tasks.register<Exec>(name) {
        dependsOn(predecessor)
        workingDir(rootProject.projectDir)
        executable = "docker"
        argumentProviders.add(CommandLineArgumentProvider {
            listOf("--context", dockerContext.get(), "build") +
                (if (dockerBuildNetwork == "host") listOf("--network", "host") else emptyList()) +
                arguments + "."
        })
    }
    previous = task
    return task
}
dockerBuild("buildKubernetesBarrierImage", listOf("-f", "deploy/docker/Dockerfile.matching",
    "--build-arg", "SIMPLEMATCH_BUILD_FIXTURE_TOOLS=ON", "--target", "fixture-publisher",
    "-t", "simplematch/kafka-fixture-publisher:$imageTag"))
dockerBuild("buildKubernetesMatchingImage", listOf("-f", "deploy/docker/Dockerfile.matching",
    "--build-arg", "SIMPLEMATCH_BUILD_FIXTURE_TOOLS=ON", "--target", "matching",
    "-t", "simplematch-matching:$imageTag"))
val auxiliaryImages = listOf("flyway-runner", "risk-matching-e2e-verifier")
for (image in auxiliaryImages) {
    dockerBuild("buildKubernetes" + image.split('-').joinToString("") {
        it.replaceFirstChar(Char::uppercaseChar)
    } + "Image", listOf("-f", "deploy/docker/Dockerfile.$image", "-t", "simplematch/$image:$imageTag"))
}
if (scenario == "resting-buy") {
    dockerBuild("buildKubernetesUnifiedMarketDataImage",
        listOf("-f", "deploy/docker/Dockerfile.unified-market-data",
            "-t", "simplematch/unified-market-data:$imageTag"))
}
for (service in bootServices) {
    dockerBuild("normalizeKubernetes" + service.substringBefore('-').replaceFirstChar(Char::uppercaseChar),
        listOf("-f", "deploy/docker/Dockerfile.kind-normalized", "--build-arg",
            "SOURCE_IMAGE=simplematch/$service:$imageTag-boot", "-t", "simplematch/$service:$imageTag"))
}
val buildInputs = registerBuildInputs("kubernetesBuildInputs", "finish")
buildInputs.configure { dependsOn(previous) }
kubernetesTest.configure {
    dependsOn(manifestTest)
    systemProperties(runProperties)
    doFirst { systemProperty("kubernetesDockerContext", dockerContext.get()) }
}
kubernetesUnifiedFocusedTest.configure {
    dependsOn(manifestTest)
    systemProperties(runProperties)
    doFirst { systemProperty("kubernetesDockerContext", dockerContext.get()) }
    mustRunAfter(buildInputs)
}
rootProject.tasks.register("verifyKubernetesUnifiedFocused") {
    group = "verification"
    description = "Builds source-bound Local images and runs #270 focused owned fault verification."
    dependsOn(buildInputs, kubernetesUnifiedFocusedTest)
    doLast {
        check(kubernetesUnifiedFocusedTest.get().state.executed &&
            !kubernetesUnifiedFocusedTest.get().state.skipped &&
            manifestTest.get().state.executed && !manifestTest.get().state.skipped) {
            "Focused Unified scenario and manifest tests must execute."
        }
    }
}
rootProject.tasks.register("verifyKubernetes") {
    group = "verification"
    description = "Builds source-bound images and verifies the selected run-owned kind scenario."
    dependsOn(buildInputs, kubernetesTest)
    doLast {
        check(kubernetesTest.get().state.executed && !kubernetesTest.get().state.skipped &&
            manifestTest.get().state.executed && !manifestTest.get().state.skipped) {
            "Required Kubernetes scenario or manifest tests did not execute."
        }
    }
}
kubernetesTest.configure { mustRunAfter(buildInputs) }
