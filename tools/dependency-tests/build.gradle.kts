import groovy.json.JsonOutput

plugins {
    `java-test-fixtures`
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

val integrationTest = sourceSets.create("integrationTest") {
    compileClasspath = configurations.testCompileClasspath.get()
    runtimeClasspath = output + configurations.testRuntimeClasspath.get()
}

configurations.named(integrationTest.annotationProcessorConfigurationName) {
    extendsFrom(configurations.testAnnotationProcessor.get())
}

dependencies {
    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.jackson.databind)
    testImplementation(libs.flyway.core)
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.kafka)
    testImplementation("org.apache.kafka:kafka-clients")
    testImplementation(testFixtures(project(":tools:recovery-evidence-verifier")))
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation(project(":services:risk-service")) { isTransitive = false }
    testImplementation(project(":services:account-service")) { isTransitive = false }
    testImplementation(project(":shared-java:simplematch-config")) { isTransitive = false }
    testImplementation("org.springframework.boot:spring-boot-test")
    testImplementation("org.springframework.boot:spring-boot-autoconfigure")
    testImplementation("org.springframework.boot:spring-boot-kafka")
    testImplementation("org.springframework.kafka:spring-kafka")
    testImplementation("org.assertj:assertj-core")
    testImplementation(project(":shared-java:simplematch-contracts")) { isTransitive = false }
    testImplementation(libs.protobuf.java)
    testRuntimeOnly("org.postgresql:postgresql")
    testImplementation("org.springframework:spring-jdbc")
    testRuntimeOnly(libs.flyway.database.postgresql)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
    testFixturesImplementation(platform(libs.spring.boot.bom))
    testFixturesImplementation(libs.junit.jupiter)
    testFixturesImplementation(libs.jackson.databind)
    testFixturesImplementation(libs.flyway.core)
    testFixturesImplementation(libs.testcontainers.postgresql)
    testFixturesImplementation(libs.testcontainers.kafka)
    testFixturesImplementation("org.apache.kafka:kafka-clients")
    testFixturesImplementation(testFixtures(project(":tools:recovery-evidence-verifier")))
    testFixturesImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testFixturesImplementation(project(":services:risk-service")) { isTransitive = false }
    testFixturesRuntimeOnly(project(":services:account-service")) { isTransitive = false }
    testFixturesImplementation(project(":shared-java:simplematch-config")) { isTransitive = false }
    testFixturesImplementation("org.springframework.boot:spring-boot-test")
    testFixturesImplementation("org.springframework.boot:spring-boot-autoconfigure")
    testFixturesImplementation("org.springframework.boot:spring-boot-kafka")
    testFixturesImplementation("org.springframework.kafka:spring-kafka")
    testFixturesImplementation("org.assertj:assertj-core")
    testFixturesImplementation("org.springframework:spring-jdbc")
}

tasks.withType<Test>().configureEach {
    systemProperty("dependencyRepoRoot", rootProject.projectDir.absolutePath)
    inputs.files(rootProject.fileTree("services") {
        include("*/src/main/resources/db/migration/**")
    })
    inputs.files(rootProject.fileTree("deploy/docker") {
        include("flyway-common/**", "flyway-local/**")
    })
    inputs.file("src/testFixtures/resources/postgres-contracts.json")
    inputs.files(listOf("risk-service", "account-service").map {
        rootProject.file("deploy/compose/$it-outbox-connector.json")
    })
    inputs.file(rootProject.file("scripts/check-service-schema-contracts.sql"))
}

tasks.test {
    testClassesDirs += integrationTest.output.classesDirs
    classpath += integrationTest.runtimeClasspath
    val owners = listOf(":services:risk-service", ":services:account-service")
    dependsOn(owners.map { "$it:classes" })
    val classes = owners.associateWith {
        project(it).extensions.getByType<JavaPluginExtension>().sourceSets.getByName("main").output.classesDirs
    }
    inputs.files(classes.values)
    doFirst {
        systemProperty("dependencyOutboxClasses", JsonOutput.toJson(classes.mapValues { entry ->
            entry.value.files.map { it.absolutePath }
        }))
    }
    exclude("**/PostgresLiveTest.class", "**/PostgresQueryPlansTest.class", "**/OutboxCdcIntegrationTest.class", "**/KafkaTransactionalFencingL2Test.class")
}

tasks.testClasses {
    dependsOn(integrationTest.classesTaskName)
}

fun registerLiveTest(name: String, testClass: String) = tasks.register<Test>(name) {
    group = "verification"
    testClassesDirs = integrationTest.output.classesDirs
    classpath = integrationTest.runtimeClasspath
    filter.includeTestsMatching("com.simplematch.tools.dependencies.$testClass")
    outputs.upToDateWhen { false }
    maxParallelForks = 1
}

registerLiveTest("postgresLiveTest", "PostgresLiveTest")
registerLiveTest("queryPlanTest", "PostgresQueryPlansTest")
registerLiveTest("txFenceTest", "KafkaTransactionalFencingL2Test")

val cdcTest = registerLiveTest("cdcTest", "OutboxCdcIntegrationTest")
rootProject.tasks.register("verifyOutboxPublicationAndRecovery") {
    group = "verification"
    description = "Verifies Risk and Account outbox publication, authorization and recovery with real PostgreSQL, Connect and Kafka."
    dependsOn(tasks.test, cdcTest, ":tools:recovery-evidence-verifier:test")
}
