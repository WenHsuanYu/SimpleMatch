plugins {
    `java-test-fixtures`
    application
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation(projects.sharedJava.marketReferenceContract)
    implementation("tools.jackson.core:jackson-databind")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

application {
    mainClass = "com.simplematch.marketreference.builder.MarketReferenceBuilderMain"
}
