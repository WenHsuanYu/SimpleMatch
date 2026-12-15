import org.springframework.boot.gradle.tasks.bundling.BootBuildImage
import org.springframework.boot.gradle.tasks.bundling.BootJar
import java.util.UUID
import org.gradle.process.CommandLineArgumentProvider
import com.github.spotbugs.snom.SpotBugsTask

plugins {
    `java-test-fixtures`
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

val integrationTest = sourceSets.create("integrationTest")

// All owned test classes are analyzed. Keep the CDC test-input and analyzer-error
// evidence that originally guarded the smaller verification subset.
listOf("test", "testFixtures", "integrationTest").forEach { sourceSet ->
    tasks.named<SpotBugsTask>("spotbugs" + sourceSet.replaceFirstChar(Char::uppercaseChar)) {
        doFirst {
            require(!requireNotNull(classes).isEmpty) {
                "SpotBugs must analyze nonempty compiled test classes"
            }
        }
        doLast {
            val report = layout.buildDirectory.file("reports/spotbugs/$sourceSet.xml").get().asFile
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
}

dependencies {
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi(libs.jackson.databind)
    testFixturesApi(libs.jackson.dataformat.yaml)
    testFixturesApi(project(":shared-java:market-reference-contract"))
    testFixturesApi(project(":shared-java:simplematch-contracts"))
    testFixturesImplementation(testFixtures(project(":tools:postgresql-bootstrap")) as ProjectDependency) {
        isTransitive = false
    }
    testFixturesApi(project(":tools:risk-matching-e2e-verifier"))
    testFixturesApi(testFixtures(project(":services:quickfix-gateway")))
    testFixturesImplementation("org.apache.kafka:kafka-clients")
    testFixturesImplementation(libs.junit.jupiter)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
    add(integrationTest.implementationConfigurationName, testFixtures(project(":tools:kubernetes-tests")))
    add(integrationTest.implementationConfigurationName, libs.junit.jupiter)
    add(integrationTest.runtimeOnlyConfigurationName, libs.junit.jupiter.engine)
    add(integrationTest.runtimeOnlyConfigurationName, libs.junit.platform.launcher)
}

require(!providers.gradleProperty("kubernetesMode").isPresent) {
    "kubernetesMode is retired; Local verification requires the authorized simplematch-local cluster."
}
val scenario = providers.gradleProperty("kubernetesScenario")
    .orElse("backend-acceptance").get()
require(scenario in setOf("risk-command", "backend-acceptance")) { "Unsupported Kubernetes scenario" }
val javaServices = if (scenario == "backend-acceptance")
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
    inputs.dir(rootProject.file("deploy/k8s"))
    inputs.file(rootProject.file("config/manifest-check.json"))
    outputs.upToDateWhen { false }
    outputs.cacheIf { false }
    maxParallelForks = 1
    mustRunAfter(tasks.test)
}

val kubernetesTest = tasks.register<Test>("kubernetesTest") {
    group = "verification"
    testClassesDirs = integrationTest.output.classesDirs
    classpath = integrationTest.runtimeClasspath
    useJUnitPlatform { includeTags("kubernetes-live") }
    filter {
        includeTestsMatching("com.simplematch.tools.kubernetes." +
            if (scenario == "backend-acceptance") "BackendAcceptanceKubernetesTest" else "RiskCommandKubernetesTest")
    }
    outputs.upToDateWhen { false }
    failOnNoDiscoveredTests.set(true)
    filter.isFailOnNoMatchingTests = true
    maxParallelForks = 1
    providers.gradlePropertiesPrefixedBy("kubernetes").get().forEach { (name, value) ->
        systemProperty(name, value)
    }
}

val imageTag = "verification-local"
require(providers.gradleProperty("kubernetesImageTag").orElse(imageTag).get() == imageTag) {
    "Local verification uses only the verification-local image tag."
}
// All Local verification uses native build caches.
// Preserve the existing Hosted image-layer/CNB policy.
val coldLayers = providers.environmentVariable("GITHUB_ACTIONS").orNull == "true"
val runProperties = providers.gradlePropertiesPrefixedBy("kubernetes").get() + mapOf(
    "verificationRepoRoot" to rootProject.projectDir.absolutePath,
    "kubernetesScenario" to scenario,
    "kubernetesImageTag" to imageTag,
    "kubernetesEvidence" to providers.gradleProperty("kubernetesEvidence")
        .orElse("out/verification/kubernetes/" + UUID.randomUUID()).get())
val imageInputs = tasks.register<JavaExec>("prepareKubernetesImageInputs") {
    group = "verification"
    dependsOn(manifestTest)
    workingDir(rootProject.projectDir)
    classpath = integrationTest.runtimeClasspath
    mainClass.set("com.simplematch.tools.kubernetes.KubernetesBuildInputs")
    systemProperties(runProperties)
    doFirst {
        systemProperty("kubernetesDockerContext", dockerContext.get())
    }
}
var previous: TaskProvider<out Task> = imageInputs
val imageTasks = mutableListOf<TaskProvider<out Task>>()
val bootImages = mutableMapOf<String, TaskProvider<BootBuildImage>>()
for (service in bootServices) {
    evaluationDependsOn(":services:$service")
    val owner = project(":services:$service")
    val predecessor = previous
    val priorImages = imageTasks.toList()
    val task = owner.tasks.register<BootBuildImage>("bootBuildKubernetesImage") {
        dependsOn(imageInputs)
        if (coldLayers) dependsOn(predecessor)
        else mustRunAfter(priorImages)
        archiveFile.set(owner.tasks.named<BootJar>("bootJar").flatMap { it.archiveFile })
        imageName.set("simplematch/$service:$imageTag" + if (coldLayers) "-boot" else "")
        imagePlatform.set("linux/amd64")
        cleanCache.set(coldLayers)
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
    bootImages[service] = task
    imageTasks.add(task)
    previous = task
}
fun dockerBuild(name: String, arguments: List<String>,
                sourceImage: TaskProvider<out Task>? = null): TaskProvider<Exec> {
    val predecessor = previous
    val priorImages = imageTasks.toList()
    val task = tasks.register<Exec>(name) {
        dependsOn(imageInputs)
        sourceImage?.let { dependsOn(it) }
        if (coldLayers) dependsOn(predecessor)
        // Local image producers share one daemon and host memory budget.
        // Order selected tasks without pulling unrelated image builds into their graph.
        else mustRunAfter(priorImages)
        workingDir(rootProject.projectDir)
        executable = "docker"
        argumentProviders.add(CommandLineArgumentProvider {
            listOf("--context", dockerContext.get(), "build", "--platform", "linux/amd64") +
                (if (coldLayers) listOf("--no-cache") else emptyList()) +
                (if (dockerBuildNetwork == "host") listOf("--network", "host") else emptyList()) +
                arguments + "."
        })
    }
    imageTasks.add(task)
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
if (scenario == "backend-acceptance") {
    dockerBuild("buildKubernetesUnifiedMarketDataImage",
        listOf("-f", "deploy/docker/Dockerfile.unified-market-data",
            "-t", "simplematch/unified-market-data:$imageTag"))
}
if (coldLayers) {
    // Hosted retains its existing transport until independently qualified.
    for (service in bootServices) {
        dockerBuild("normalizeKubernetes" + service.substringBefore('-').replaceFirstChar(Char::uppercaseChar),
            listOf("-f", "deploy/docker/Dockerfile.kind-normalized", "--build-arg",
                "SOURCE_IMAGE=simplematch/$service:$imageTag-boot", "-t", "simplematch/$service:$imageTag"),
            bootImages.getValue(service))
    }
}
kubernetesTest.configure {
    dependsOn(imageInputs, imageTasks)
    systemProperties(runProperties)
    doFirst { systemProperty("kubernetesDockerContext", dockerContext.get()) }
}
