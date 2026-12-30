plugins {
    `kotlin-dsl`
}

dependencyLocking {
    lockAllConfigurations()
}

dependencies {
    implementation(libs.errorprone.gradle.plugin)
    implementation(libs.spring.boot.gradle.plugin)
    implementation(libs.spotbugs.gradle.plugin)
}
