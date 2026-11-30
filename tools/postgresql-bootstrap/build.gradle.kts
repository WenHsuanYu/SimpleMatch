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

application {
    mainClass.set("com.simplematch.tools.postgresql.PostgresBootstrapMain")
}

tasks.withType<Test>().configureEach {
    systemProperty("postgresBootstrapMainClasspath", sourceSets.main.get().runtimeClasspath.asPath)
}

tasks.test {
    exclude("**/PostgresBootstrapIntegrationTest.class")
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

rootProject.tasks.named("verifyPostgres") {
    dependsOn(postgresBootstrapTest)
}
