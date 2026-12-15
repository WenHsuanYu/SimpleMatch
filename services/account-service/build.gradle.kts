plugins {
    id("simplematch.spring-service")
}

apply(plugin = "org.flywaydb.flyway")

configure<org.flywaydb.gradle.FlywayExtension> {
    schemas = arrayOf("account_service")
}

val integrationTest = sourceSets.create("integrationTest") {
    compileClasspath = sourceSets.main.get().output + configurations.testCompileClasspath.get()
    runtimeClasspath = output + sourceSets.main.get().output + configurations.testRuntimeClasspath.get()
    resources.srcDir(rootProject.file("shared-java/simplematch-contracts/src/test/resources"))
}

configurations.named(integrationTest.annotationProcessorConfigurationName) {
    extendsFrom(configurations.testAnnotationProcessor.get())
}

dependencies {
    implementation(project(":shared-java:market-reference-contract"))
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.cloud:spring-cloud-starter")
    implementation(libs.grpc.netty.shaded)
    implementation(libs.grpc.protobuf)
    implementation(libs.grpc.stub)
    implementation("org.springframework.boot:spring-boot-starter-opentelemetry")
    implementation("io.micrometer:micrometer-registry-prometheus")
    implementation(libs.otel.grpc)
    compileOnly(libs.lombok)
    annotationProcessor(platform(libs.spring.boot.bom))
    annotationProcessor(libs.lombok)

    testImplementation(testFixtures(project(":shared-java:simplematch-config")))
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.testcontainers.kafka)
    testImplementation(libs.flyway.core)
    testRuntimeOnly(libs.flyway.database.postgresql)
    testImplementation("org.springframework:spring-jdbc")
}

tasks.test {
    testClassesDirs += integrationTest.output.classesDirs
    classpath += integrationTest.runtimeClasspath
}

tasks.testClasses {
    dependsOn(integrationTest.classesTaskName)
}
