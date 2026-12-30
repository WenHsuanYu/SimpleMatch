plugins {
    `java-test-fixtures`
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    testFixturesApi(platform(libs.spring.boot.bom))
    testFixturesApi("tools.jackson.core:jackson-databind")

    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
