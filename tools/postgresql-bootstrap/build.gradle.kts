plugins {
    `java-library`
    `java-test-fixtures`
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi(libs.testcontainers.postgresql)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
}

sourceSets.testFixtures {
    resources.srcDir(rootProject.file("deploy/k8s/overlays/local/postgresql"))
}

// Do not load an authenticated plugin during ordinary builds or CI.
if (providers.gradleProperty("rewritePreview").orNull == "true") {
    apply(from = rootProject.file("gradle/openrewrite-preview.gradle.kts"))
}
