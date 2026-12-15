plugins {
    `java-test-fixtures`
    application
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

apply(plugin = "org.flywaydb.flyway")

configure<org.flywaydb.gradle.FlywayExtension> {
    schemas = arrayOf("unified_market_data")
}

val integrationTest = sourceSets.create("integrationTest") {
    compileClasspath = configurations.testCompileClasspath.get()
    runtimeClasspath = output + configurations.testRuntimeClasspath.get()
}

configurations.named(integrationTest.annotationProcessorConfigurationName) {
    extendsFrom(configurations.testAnnotationProcessor.get())
}

// The PostgreSQL owner is independently buildable while the source-backed
// Kafka/gRPC runtime is migrated from the historical Projection module.
dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(project(":shared-java:simplematch-contracts"))
    implementation(project(":shared-java:simplematch-config"))
    implementation("com.zaxxer:HikariCP")
    implementation("org.apache.kafka:kafka-clients")
    implementation(libs.grpc.stub)
    implementation(libs.grpc.protobuf)
    implementation(libs.grpc.netty.shaded)
    implementation(libs.otel.grpc)
    implementation("io.micrometer:micrometer-registry-prometheus")
    implementation("io.prometheus:prometheus-metrics-exporter-httpserver")
    implementation("io.opentelemetry:opentelemetry-sdk")
    implementation("io.opentelemetry:opentelemetry-exporter-otlp")
    implementation(libs.flyway.core)
    runtimeOnly(libs.flyway.database.postgresql)
    implementation("org.postgresql:postgresql")
    // Resolve pgjdbc's classfile annotations without adding a runtime dependency.
    compileOnly(libs.checker.qual)

    testCompileOnly(libs.checker.qual)
    // Resolve HikariCP's optional health-check types during test analysis.
    testCompileOnly(libs.metrics.healthchecks)
    testImplementation(testFixtures(project(":shared-java:simplematch-config")))
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("io.opentelemetry:opentelemetry-sdk-testing")
    testImplementation("org.springframework:spring-jdbc")
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.kafka)
    testRuntimeOnly(libs.junit.platform.launcher)
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi(testFixtures(project(":tools:postgresql-bootstrap")))
    testFixturesApi("com.zaxxer:HikariCP")
    testFixturesApi("org.postgresql:postgresql")
    testFixturesImplementation(libs.flyway.core)
    testFixturesImplementation(libs.testcontainers.postgresql)
    testFixturesImplementation("org.assertj:assertj-core")
    testFixturesRuntimeOnly(libs.flyway.database.postgresql)
    testFixturesCompileOnly(libs.checker.qual)
    testFixturesCompileOnly(libs.metrics.healthchecks)
}

tasks.test {
    testClassesDirs += integrationTest.output.classesDirs
    classpath += integrationTest.runtimeClasspath
}

tasks.testClasses {
    dependsOn(integrationTest.classesTaskName)
}

application {
    mainClass.set("com.simplematch.unifiedmarketdata.store.UnifiedMarketDataApplication")
}
