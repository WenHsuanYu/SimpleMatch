plugins {
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(projects.sharedJava.simplematchConfig)
    testImplementation(projects.sharedJava.simplematchContracts)
    testImplementation(projects.services.riskService)
    testImplementation(projects.services.accountService)
    testImplementation(testFixtures(projects.tools.recoveryEvidenceVerifier))
    testImplementation(testFixtures(projects.tools.postgresqlBootstrap))
    testImplementation("tools.jackson.core:jackson-databind")
    testImplementation("org.testcontainers:testcontainers-kafka")
    testImplementation("org.apache.kafka:kafka-clients")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.boot:spring-boot-starter-kafka")
    testImplementation("org.springframework:spring-jdbc")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.flywaydb:flyway-core")
    testRuntimeOnly("org.flywaydb:flyway-database-postgresql")
    testRuntimeOnly("org.postgresql:postgresql")
}

val repoRoot = isolated.rootProject.projectDirectory
val testSourceSet = sourceSets.named("test")

tasks.withType<Test>().configureEach {
    systemProperty("dependencyRepoRoot", repoRoot.asFile.absolutePath)
    inputs.files(
        repoRoot.dir("services").asFileTree.matching {
            include("*/src/main/resources/db/migration/**")
        }
    )
    inputs.files(
        listOf("risk-service", "account-service").map {
            repoRoot.file("deploy/k8s/base/cdc/$it-outbox-connector.json")
        }
    )
}

tasks.named<Test>("test") {
    useJUnitPlatform {
        excludeTags("live")
    }
}

fun registerLiveTest(name: String, testClass: String) = tasks.register<Test>(name) {
    group = "verification"
    testClassesDirs = files(testSourceSet.map { it.output.classesDirs })
    classpath = files(testSourceSet.map { it.runtimeClasspath })
    filter.includeTestsMatching("com.simplematch.tools.dependencies.$testClass")
    outputs.upToDateWhen { false }
}

registerLiveTest("postgresLiveTest", "PostgresLiveTest")
registerLiveTest("queryPlanTest", "PostgresQueryPlansTest")
registerLiveTest("txFenceTest", "KafkaTransactionalFencingL2Test")
val cdcTest = registerLiveTest("cdcTest", "OutboxCdcIntegrationTest")
cdcTest.configure {
    systemProperty("junit.jupiter.execution.parallel.enabled", "true")
    systemProperty("junit.jupiter.execution.parallel.mode.default", "concurrent")
    systemProperty("junit.jupiter.execution.parallel.config.strategy", "fixed")
    systemProperty("junit.jupiter.execution.parallel.config.fixed.parallelism", "3")
}

tasks.register("verifyOutboxPublicationAndRecovery") {
    group = "verification"
    description = "Verifies Risk and Account outbox publication, authorization and recovery with real PostgreSQL, Connect and Kafka."
    dependsOn(tasks.named("test"), cdcTest, ":tools:recovery-evidence-verifier:test")
}
