plugins {
    application
    `java-library`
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

val verifierRuntimeClasspath = configurations.named("runtimeClasspath")

// The standalone observer uses Log4j2; Spring's test starter also pulls an inverse bridge.
configurations.named("testRuntimeClasspath") {
    exclude(group = "org.apache.logging.log4j", module = "log4j-to-slf4j")
    exclude(group = "ch.qos.logback", module = "logback-classic")
}

dependencies {
    implementation(project(":shared-java:simplematch-contracts"))
    implementation(project(":shared-java:market-reference-contract"))
    implementation(platform(libs.spring.boot.bom))
    implementation(libs.jackson.databind)
    implementation(libs.grpc.netty.shaded)
    implementation(libs.grpc.protobuf)
    implementation(libs.grpc.stub)
    implementation("org.apache.kafka:kafka-clients")

    runtimeOnly(libs.log4j.core)
    runtimeOnly(libs.log4j.slf4j2.impl)

    compileOnly(libs.spotbugs.annotations)
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.kafka:spring-kafka-test")
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
    testFixturesApi(project(":shared-java:simplematch-contracts"))
}

val verifyLoggingRuntime = tasks.register("verifyLoggingRuntime") {
    group = "verification"
    description = "Verifies the standalone verifier has one Log4j2 SLF4J runtime."

    doLast {
        val coordinates = verifierRuntimeClasspath.get()
            .resolvedConfiguration
            .resolvedArtifacts
            .map { "${it.moduleVersion.id.group}:${it.name}" }
            .toSet()
        val required = setOf(
            "org.apache.logging.log4j:log4j-core",
            "org.apache.logging.log4j:log4j-slf4j2-impl"
        )
        val conflicting = setOf(
            "ch.qos.logback:logback-classic",
            "org.slf4j:slf4j-simple",
            "org.slf4j:slf4j-nop",
            "org.slf4j:slf4j-jdk14",
            "org.slf4j:slf4j-reload4j",
            "org.apache.logging.log4j:log4j-to-slf4j"
        ).intersect(coordinates)

        check(coordinates.containsAll(required)) {
            "Verifier runtime is missing required Log4j2 SLF4J artifacts: ${required - coordinates}"
        }
        check(conflicting.isEmpty()) {
            "Verifier runtime contains conflicting logging artifacts: $conflicting"
        }
    }
}

tasks.test {
    testClassesDirs += integrationTest.output.classesDirs
    classpath += integrationTest.runtimeClasspath
    dependsOn(verifyLoggingRuntime)
}

tasks.testClasses {
    dependsOn(integrationTest.classesTaskName)
}

application {
    mainClass.set("com.simplematch.tools.riskmatchinge2e.RiskMatchingE2eVerifierMain")
}
