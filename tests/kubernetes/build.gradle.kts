plugins {
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(libs.fabric8.kubernetes.client)
    testImplementation("tools.jackson.core:jackson-databind")
    testImplementation("tools.jackson.dataformat:jackson-dataformat-yaml")
    testImplementation(projects.sharedJava.marketReferenceContract)
    testImplementation(projects.sharedJava.simplematchContracts)
    testImplementation(projects.tests.e2e)
    testImplementation(testFixtures(projects.services.quickfixGateway))
    testImplementation("org.apache.kafka:kafka-clients")
    testImplementation("org.springframework:spring-jdbc")
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.postgresql:postgresql")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

val repoRoot = isolated.rootProject.projectDirectory
val dockerContext = providers.gradleProperty("kubernetesDockerContext").orElse("default")
val imageTag = "local"
val buildParallelism = providers.gradleProperty("simplematchBuildParallelism")
    .orElse((Runtime.getRuntime().availableProcessors()).coerceAtLeast(2).toString())
val javaServices = listOf(
    "account-service", "risk-service", "trade-ledger",
    "quickfix-gateway", "market-data-service", "trading-query"
)

tasks.withType<Test>().configureEach {
    systemProperty("verificationRepoRoot", repoRoot.asFile.absolutePath)
}

tasks.named<Test>("test") {
    useJUnitPlatform {
        excludeTags("kubernetes-live", "manifest")
    }
}

val testSourceSet = sourceSets.named("test")

val manifestTest = tasks.register<Test>("manifestTest") {
    group = "verification"
    description = "Validates Local manifests with kustomize and kubeconform strict schemas."
    testClassesDirs = files(testSourceSet.map { it.output.classesDirs })
    classpath = files(testSourceSet.map { it.runtimeClasspath })
    useJUnitPlatform { includeTags("manifest") }
    inputs.dir(repoRoot.dir("deploy/k8s"))
    inputs.file(repoRoot.file("config/manifest-check.json"))
    mustRunAfter(tasks.named("test"))
}

fun registerDockerImage(name: String, target: String, imageName: String) =
    tasks.register<Exec>(name) {
        group = "verification"
        dependsOn(manifestTest)
        workingDir(repoRoot.asFile)
        executable = "docker"
        args(
            "--context", dockerContext.get(),
            "build", "--platform", "linux/amd64",
            "-f", "deploy/docker/Dockerfile.matching",
            "--build-arg", "SIMPLEMATCH_BUILD_PARALLELISM=${buildParallelism.get()}",
            "--target", target,
            "-t", "$imageName:$imageTag",
            "."
        )
    }

val matchingImage = registerDockerImage(
    "buildKubernetesMatchingImage", "matching", "simplematch-matching"
)

tasks.register<Test>("kubernetesTest") {
    group = "verification"
    dependsOn(
        matchingImage,
        javaServices.map { ":services:$it:bootBuildKubernetesImage" }
    )
    testClassesDirs = files(testSourceSet.map { it.output.classesDirs })
    classpath = files(testSourceSet.map { it.runtimeClasspath })
    useJUnitPlatform { includeTags("kubernetes-live") }
    outputs.upToDateWhen { false }
}
