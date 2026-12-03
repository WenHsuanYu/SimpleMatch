plugins {
    application
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation("org.postgresql:postgresql")
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.testcontainers.postgresql)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
}

// Do not load an authenticated plugin during ordinary builds or CI.
if (providers.gradleProperty("rewritePreview").orNull == "true") {
    apply(from = rootProject.file("gradle/openrewrite-preview.gradle.kts"))
}

application {
    mainClass.set("com.simplematch.tools.postgresql.PostgresBootstrapMain")
}

tasks.withType<Test>().configureEach {
    systemProperty("postgresBootstrapMainClasspath", sourceSets.main.get().runtimeClasspath.asPath)
}

tasks.test {
    exclude("**/PostgresBootstrapIntegrationTest.class")
    exclude("**/PostgresPublicationsIntegrationTest.class")
}

val postgresBootstrapTest = tasks.register<Test>("postgresBootstrapTest") {
    group = "verification"
    description = "Verifies privileged bootstrap and role isolation on disposable PostgreSQL 18.4."
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter.includeTestsMatching("com.simplematch.tools.postgresql.PostgresBootstrapIntegrationTest")
    outputs.upToDateWhen { false }
    maxParallelForks = 1
}

val postgresPublicationsTest = tasks.register<Test>("postgresPublicationsTest") {
    group = "verification"
    description = "Verifies exact Risk/Account CDC publications and privileges on PostgreSQL 18.4."
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter.includeTestsMatching("com.simplematch.tools.postgresql.PostgresPublicationsIntegrationTest")
    outputs.upToDateWhen { false }
    maxParallelForks = 1
}

tasks.register<JavaExec>("postgresPublicationProvision") {
    group = "application"
    description = "Provisions critical CDC publications on an independently attested run-owned database."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set("com.simplematch.tools.postgresql.PostgresPublicationsMain")
}

tasks.register<JavaExec>("postgresPublicationReadiness") {
    group = "verification"
    description = "Verifies precreated publications and restricted CDC authentication before Connect."
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass.set("com.simplematch.tools.postgresql.PostgresPublicationReadinessMain")
}

rootProject.tasks.named("verifyPostgres") {
    dependsOn(postgresBootstrapTest)
    dependsOn(postgresPublicationsTest)
}
