plugins {
    `java-test-fixtures`
    id("simplematch.spring-service")
}

apply(plugin = "org.flywaydb.flyway")

configure<org.flywaydb.gradle.FlywayExtension> {
    schemas = arrayOf("query_service")
}

val integrationTest = sourceSets.create("integrationTest") {
    compileClasspath = configurations.testCompileClasspath.get()
    runtimeClasspath = output + configurations.testRuntimeClasspath.get()
}

configurations.named(integrationTest.annotationProcessorConfigurationName) {
    extendsFrom(configurations.testAnnotationProcessor.get())
}

configurations.named("testFixturesCompileClasspath") {
    shouldResolveConsistentlyWith(configurations.compileClasspath.get())
}

dependencies {
    implementation(project(":shared-java:market-reference-contract"))
    implementation("com.fasterxml.jackson.datatype:jackson-datatype-jsr310")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-opentelemetry")
    implementation("io.micrometer:micrometer-registry-prometheus")
    implementation("org.springframework.boot:spring-boot-starter-security")
    implementation("org.springframework.security:spring-security-oauth2-resource-server")

    testImplementation("org.springframework.security:spring-security-test")
    testImplementation("io.opentelemetry:opentelemetry-sdk-testing")
    testImplementation("org.springframework.kafka:spring-kafka-test")
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation(libs.flyway.core)
    testImplementation("org.springframework:spring-jdbc")
    testImplementation(libs.testcontainers.core)
    testImplementation(libs.testcontainers.postgresql)
    testRuntimeOnly(libs.flyway.database.postgresql)
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi("org.springframework:spring-jdbc")
    testFixturesImplementation(project(":shared-java:market-reference-contract"))
    testFixturesImplementation(project(":shared-java:simplematch-contracts"))
    testFixturesImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testFixturesImplementation(testFixtures(project(":shared-java:simplematch-config")) as ProjectDependency) {
        isTransitive = false
    }
    testFixturesImplementation(libs.jackson.databind)
    testFixturesImplementation("org.springframework.boot:spring-boot")
    testFixturesImplementation("org.springframework:spring-test")
    testFixturesImplementation(libs.testcontainers.postgresql)
    testFixturesImplementation(libs.flyway.core)
    testFixturesRuntimeOnly(libs.flyway.database.postgresql)
    testFixturesAnnotationProcessor(platform(libs.spring.boot.bom))
}

sourceSets.testFixtures {
    resources.srcDir(rootProject.file("shared-java/market-reference-contract/src/test/resources"))
}

tasks.named<ProcessResources>(integrationTest.processResourcesTaskName) {
    listOf("query-service", "quickfix-gateway").forEach { service ->
        from(rootProject.file("services/$service/src/main/resources/application.yaml")) {
            into("kubernetes-secret-contract/$service")
        }
    }
}

tasks.test {
    testClassesDirs += integrationTest.output.classesDirs
    classpath += integrationTest.runtimeClasspath
    maxParallelForks = 1
    outputs.upToDateWhen { false }
}

tasks.testClasses {
    dependsOn(integrationTest.classesTaskName)
}
