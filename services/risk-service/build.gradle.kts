plugins {
    id("simplematch.spring-service")
    id("simplematch.flyway-service")
}

dependencies {
    implementation(project(":shared-java:market-reference-contract"))
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("io.micrometer:micrometer-registry-prometheus")
    implementation("com.fasterxml.jackson.core:jackson-databind")
    implementation(libs.grpc.netty.shaded)
    implementation(libs.grpc.protobuf)
    implementation(libs.grpc.stub)
    implementation("org.springframework.boot:spring-boot-starter-opentelemetry")
    implementation(libs.otel.grpc)
    compileOnly(libs.errorprone.annotations)

    testImplementation(project(":services:account-service"))
    testImplementation(testFixtures(project(":shared-java:simplematch-config")))
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.flyway.core)
    testRuntimeOnly(libs.flyway.database.postgresql)
}

simpleMatchFlyway {
    serviceId.set("risk-service")
    schemaName.set("risk_service")
}

// The actual approved delivery is not part of the ordinary source checkout.
tasks.test {
    useJUnitPlatform { excludeTags("approved-local-artifact") }
}

tasks.register<Test>("approvedLocalArtifactTest") {
    group = "verification"
    description = "Verifies Risk against the approved Local Market Reference delivery."
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform { includeTags("approved-local-artifact") }
    failOnNoDiscoveredTests.set(true)
    val approved = rootProject.file("config/market-reference/approved/local/2026-08-17")
    inputs.files(listOf("market_reference.json", "market_reference.sha256",
        "approval-report.json", "derivation-review.json").map { approved.resolve(it) })
}
