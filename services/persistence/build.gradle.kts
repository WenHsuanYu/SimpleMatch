plugins {
    `java-test-fixtures`
    id("simplematch.spring-service")
}

apply(plugin = "org.flywaydb.flyway")

configure<org.flywaydb.gradle.FlywayExtension> {
    schemas = arrayOf("persistence")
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
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("io.micrometer:micrometer-registry-prometheus")
    implementation("org.springframework.boot:spring-boot-starter-opentelemetry")

    testImplementation("io.opentelemetry:opentelemetry-sdk-testing")
    testImplementation(testFixtures(project(":shared-java:simplematch-config")))
    testImplementation(testFixtures(project(":tools:postgresql-bootstrap")))
    testImplementation(libs.testcontainers.postgresql)
    testImplementation(libs.flyway.core)
    testRuntimeOnly(libs.flyway.database.postgresql)
    testImplementation("org.springframework:spring-jdbc")
    testImplementation("org.springframework.kafka:spring-kafka-test")
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi(testFixtures(project(":tools:postgresql-bootstrap")))
    testFixturesApi("org.springframework:spring-jdbc")
    testFixturesImplementation(libs.testcontainers.postgresql)
    testFixturesImplementation(libs.flyway.core)
    testFixturesRuntimeOnly(libs.flyway.database.postgresql)
    testFixturesAnnotationProcessor(platform(libs.spring.boot.bom))
}

tasks.test {
    testClassesDirs += integrationTest.output.classesDirs
    classpath += integrationTest.runtimeClasspath
}

tasks.testClasses {
    dependsOn(integrationTest.classesTaskName)
}
