plugins {
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
    `java-test-fixtures`
}

dependencies {
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi(libs.jackson.databind)
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.jupiter.engine)
    testRuntimeOnly(libs.junit.platform.launcher)
}
