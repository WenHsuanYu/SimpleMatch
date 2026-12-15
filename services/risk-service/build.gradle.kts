plugins {
    `java-test-fixtures`
    id("simplematch.spring-service")
}

apply(plugin = "org.flywaydb.flyway")

configure<org.flywaydb.gradle.FlywayExtension> {
    schemas = arrayOf("risk_service")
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
    compileOnly(libs.lombok)
    annotationProcessor(platform(libs.spring.boot.bom))
    annotationProcessor(libs.lombok)
    // SpotBugs needs the annotations on compiled Risk and Account classes.
    testCompileOnly(libs.lombok)

    testImplementation(project(":services:account-service"))
    testImplementation(testFixtures(project(":shared-java:simplematch-config")))
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.flyway.core)
    testRuntimeOnly(libs.flyway.database.postgresql)
    testFixturesApi(libs.grpc.stub)
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesAnnotationProcessor(platform(libs.spring.boot.bom))
}


tasks.test {
    testClassesDirs += integrationTest.output.classesDirs
    classpath += integrationTest.runtimeClasspath
}

tasks.testClasses {
    dependsOn(integrationTest.classesTaskName)
}
