plugins {
    `java-test-fixtures`
    id("simplematch.spring-service")
}

apply(plugin = "org.flywaydb.flyway")

configure<org.flywaydb.gradle.FlywayExtension> {
    schemas = arrayOf("quickfix_gateway")
}

val integrationTest = sourceSets.create("integrationTest") {
    compileClasspath = configurations.testCompileClasspath.get()
    runtimeClasspath = output + configurations.testRuntimeClasspath.get()
    resources.srcDir(rootProject.file("shared-java/simplematch-contracts/src/test/resources"))
}

configurations.named(integrationTest.annotationProcessorConfigurationName) {
    extendsFrom(configurations.testAnnotationProcessor.get())
}

dependencies {
    implementation(project(":shared-java:market-reference-contract"))
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("io.micrometer:micrometer-registry-prometheus")
    implementation(libs.grpc.netty.shaded)
    implementation("org.springframework.boot:spring-boot-starter-opentelemetry")
    implementation(libs.otel.grpc)
    implementation(libs.quickfixj.core)
    implementation(libs.quickfixj.messages.fix44)

    compileOnly(libs.lombok)
    annotationProcessor(platform(libs.spring.boot.bom))
    annotationProcessor(libs.lombok)
    annotationProcessor("org.springframework.boot:spring-boot-configuration-processor")

    testImplementation(testFixtures(project(":shared-java:simplematch-config")))
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.kafka)
    testImplementation("io.opentelemetry:opentelemetry-sdk-testing")
    testImplementation(libs.flyway.core)
    testRuntimeOnly(libs.flyway.database.postgresql)
    testImplementation("org.springframework:spring-jdbc")
    testImplementation("org.springframework.kafka:spring-kafka-test")
    testFixturesImplementation(platform(libs.spring.boot.bom))
    testFixturesImplementation(project(":shared-java:market-reference-contract"))
    testFixturesImplementation(project(":shared-java:simplematch-contracts"))
    testFixturesImplementation(libs.quickfixj.core)
    testFixturesImplementation(libs.quickfixj.messages.fix44)
    testFixturesImplementation(libs.jackson.databind)
    testFixturesImplementation("org.assertj:assertj-core")
}

// Fixtures use the main JAR's FIX log redaction, but declare their own client libraries.
// Do not export the server's Spring/Kubernetes runtime to protocol-test consumers.
configurations.named("testFixturesApi") {
    dependencies.withType<org.gradle.api.artifacts.ProjectDependency>().configureEach {
        isTransitive = false
    }
}

tasks.withType<Test>().configureEach {
    jvmArgs(
        "--enable-native-access=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow"
    )
}

tasks.test {
    testClassesDirs += integrationTest.output.classesDirs
    classpath += integrationTest.runtimeClasspath
    filter {
        excludeTestsMatching("com.simplematch.quickfixgateway.fix.QuickFixLiveCertificationTest")
    }
}

tasks.testClasses {
    dependsOn(integrationTest.classesTaskName)
}

fun Test.configureLiveCertification(testClassName: String) {
    testClassesDirs = integrationTest.output.classesDirs
    classpath = integrationTest.runtimeClasspath
    doNotTrackState(
        "Runs against a live FIX endpoint and writes evidence outside Gradle-managed outputs."
    )
    filter {
        includeTestsMatching(testClassName)
    }
}

tasks.register<Test>("liveCertificationTest") {
    group = "verification"
    description = "Runs the opt-in external QuickFIX gateway live certification."
    configureLiveCertification("com.simplematch.quickfixgateway.fix.QuickFixLiveCertificationTest")
}
