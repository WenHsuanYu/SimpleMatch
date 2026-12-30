plugins {
    id("simplematch.java-conventions")
    id("simplematch.java-quality")
}

dependencies {
    implementation(projects.sharedJava.simplematchContracts)
    implementation(projects.sharedJava.marketReferenceContract)
    implementation(platform(libs.spring.boot.bom))
    implementation("tools.jackson.core:jackson-databind")
    implementation("io.grpc:grpc-netty")
    implementation("io.grpc:grpc-protobuf")
    implementation("io.grpc:grpc-stub")
    implementation("org.apache.kafka:kafka-clients")
    implementation("org.springframework:spring-jdbc")

    runtimeOnly("org.apache.logging.log4j:log4j-core")
    runtimeOnly("org.apache.logging.log4j:log4j-slf4j2-impl")

    testImplementation(projects.services.riskService)
    testImplementation(projects.services.accountService)
    testImplementation(testFixtures(projects.tools.postgresqlBootstrap))
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.kafka:spring-kafka-test")
    testImplementation("org.flywaydb:flyway-core")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.flywaydb:flyway-database-postgresql")
    testRuntimeOnly("org.postgresql:postgresql")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
