plugins {
    `java-library`
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    api(platform(libs.spring.boot.bom))
    api("org.springframework.boot:spring-boot")
    api("org.springframework.boot:spring-boot-autoconfigure")
    api("io.micrometer:micrometer-core")
    compileOnly("org.springframework.kafka:spring-kafka")
    implementation(libs.java.uuid.generator)

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
