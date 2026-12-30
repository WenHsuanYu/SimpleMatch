plugins {
    `java-library`
    `java-test-fixtures`
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    api(platform(libs.spring.boot.bom))
    implementation("tools.jackson.core:jackson-databind")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
