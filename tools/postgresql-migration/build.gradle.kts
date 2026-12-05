plugins {
    application
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

application {
    mainClass.set("com.simplematch.tools.postgresql.PostgresOwnerMigrationMain")
}

tasks.named<JavaExec>("run") {
    workingDir = rootProject.projectDir
}

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(project(":tools:postgresql-bootstrap"))
    implementation(libs.flyway.core)
    runtimeOnly(libs.flyway.database.postgresql)
    implementation("org.postgresql:postgresql")
    // Resolve pgjdbc's classfile annotations used by the PostgreSQL test fixtures.
    testCompileOnly(libs.checker.qual)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.testcontainers.postgresql)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    exclude("**/PostgresMigrationIntegrationTest.class")
}

val postgresMigrationTest = tasks.register<Test>("postgresMigrationTest") {
    group = "verification"
    description = "Tests nonprivileged Flyway installation and runtime grants on PostgreSQL 18.4."
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter.includeTestsMatching("com.simplematch.tools.postgresql.PostgresMigrationIntegrationTest")
    outputs.upToDateWhen { false }
    maxParallelForks = 1
}

rootProject.tasks.named("verifyPostgres") {
    dependsOn(postgresMigrationTest)
}
